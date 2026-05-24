from __future__ import annotations

import argparse
import os
from pathlib import Path
from urllib.parse import unquote, urlparse
from uuid import uuid4

import duckdb
from deltalake import DeltaTable, write_deltalake
from rich.console import Console
from rich.table import Table

DEFAULT_DELTA_TABLE = Path("data/lake/bronze/yellow_trips")
BASE_COLUMNS = (
    "tpep_pickup_datetime",
    "tpep_dropoff_datetime",
    "passenger_count",
    "trip_distance",
    "fare_amount",
    "tip_amount",
    "PULocationID",
    "DOLocationID",
    "_ingested_at",
    "_source_file",
    "_batch_id",
)
REQUIRED_COLUMNS = (
    "tpep_pickup_datetime",
    "tpep_dropoff_datetime",
    "passenger_count",
    "trip_distance",
    "fare_amount",
    "tip_amount",
    "PULocationID",
    "DOLocationID",
)

console = Console()


def local_path_from_delta_uri(uri: str) -> str:
    decoded = unquote(uri)
    if not decoded.startswith("file://"):
        return decoded

    parsed = urlparse(decoded)
    path = unquote(parsed.path)
    if parsed.netloc:
        path = f"//{parsed.netloc}{path}"
    if os.name == "nt" and len(path) >= 3 and path[0] == "/" and path[2] == ":":
        path = path[1:]
    return path


def active_delta_files(delta_table: DeltaTable) -> list[str]:
    return [local_path_from_delta_uri(uri) for uri in delta_table.file_uris()]


def validate_table_schema(delta_table: DeltaTable) -> None:
    available = {field.name for field in delta_table.schema().fields}
    missing = [column for column in REQUIRED_COLUMNS if column not in available]
    if missing:
        raise SystemExit(
            "Bronze Delta table is missing required columns: " + ", ".join(missing)
        )


def build_cdc_updates(
    connection: duckdb.DuckDBPyConnection,
    file_paths: list[str],
    row_count: int,
    batch_id: str,
):
    sample_size = int(row_count)
    return connection.execute(
        f"""
        select
            tpep_pickup_datetime,
            tpep_dropoff_datetime,
            passenger_count,
            trip_distance,
            round(
                fare_amount * case when random() < 0.5 then 0.90 else 1.10 end,
                2
            ) as fare_amount,
            tip_amount,
            PULocationID,
            DOLocationID,
            current_timestamp as _ingested_at,
            coalesce(_source_file, 'simulate_cdc_update') as _source_file,
            ? as _batch_id,
            'UPDATE' as _cdc_operation,
            tpep_pickup_datetime
                + (
                    cast(2 + floor(random() * 4) as integer) * interval '1 day'
                ) as _event_time
        from (
            select
                tpep_pickup_datetime,
                tpep_dropoff_datetime,
                passenger_count,
                trip_distance,
                fare_amount,
                tip_amount,
                PULocationID,
                DOLocationID,
                _source_file
            from read_parquet(?, union_by_name = true)
            where tpep_pickup_datetime is not null
              and fare_amount is not null
        ) using sample reservoir({sample_size} rows)
        """,
        [batch_id, file_paths],
    ).to_arrow_table()


def build_schema_drift_rows(
    connection: duckdb.DuckDBPyConnection,
    file_paths: list[str],
    row_count: int,
    batch_id: str,
):
    sample_size = int(row_count)
    return connection.execute(
        f"""
        select
            tpep_pickup_datetime,
            tpep_dropoff_datetime,
            passenger_count,
            trip_distance,
            fare_amount,
            tip_amount,
            PULocationID,
            DOLocationID,
            current_timestamp as _ingested_at,
            coalesce(_source_file, 'simulate_schema_drift') as _source_file,
            ? as _batch_id,
            'INSERT' as _cdc_operation,
            tpep_pickup_datetime
                + (
                    cast(2 + floor(random() * 4) as integer) * interval '1 day'
                ) as _event_time,
            round(random() * 5.00, 2) as congestion_surcharge_v2
        from (
            select
                tpep_pickup_datetime,
                tpep_dropoff_datetime,
                passenger_count,
                trip_distance,
                fare_amount,
                tip_amount,
                PULocationID,
                DOLocationID,
                _source_file
            from read_parquet(?, union_by_name = true)
            where tpep_pickup_datetime is not null
        ) using sample reservoir({sample_size} rows)
        """,
        [batch_id, file_paths],
    ).to_arrow_table()


def append_with_schema_merge(table_path: Path, arrow_table) -> None:
    write_deltalake(
        str(table_path),
        arrow_table,
        mode="append",
        schema_mode="merge",
    )


def simulate_cdc(
    table_path: Path,
    update_rows: int,
    drift_rows: int,
    dry_run: bool,
) -> tuple[int, int]:
    delta_table = DeltaTable(str(table_path))
    validate_table_schema(delta_table)
    file_paths = active_delta_files(delta_table)
    if not file_paths:
        raise SystemExit(f"No active data files found in Delta table: {table_path}")

    update_batch_id = str(uuid4())
    drift_batch_id = str(uuid4())

    with duckdb.connect(":memory:") as connection:
        with console.status("Sampling rows from active bronze Delta snapshot..."):
            cdc_updates = build_cdc_updates(
                connection=connection,
                file_paths=file_paths,
                row_count=update_rows,
                batch_id=update_batch_id,
            )
            schema_drift = build_schema_drift_rows(
                connection=connection,
                file_paths=file_paths,
                row_count=drift_rows,
                batch_id=drift_batch_id,
            )

    if cdc_updates.num_rows != update_rows:
        console.print(
            f"[yellow]Requested {update_rows:,} update rows, sampled "
            f"{cdc_updates.num_rows:,}.[/yellow]"
        )
    if schema_drift.num_rows != drift_rows:
        console.print(
            f"[yellow]Requested {drift_rows:,} schema drift rows, sampled "
            f"{schema_drift.num_rows:,}.[/yellow]"
        )

    if not dry_run:
        with console.status("Appending CDC update rows with schema merge..."):
            append_with_schema_merge(table_path, cdc_updates)
        with console.status("Appending schema drift rows with schema merge..."):
            append_with_schema_merge(table_path, schema_drift)

    summary = Table(title="CDC simulation")
    summary.add_column("Batch")
    summary.add_column("Rows", justify="right")
    summary.add_column("Operation")
    summary.add_column("Schema Change")
    summary.add_row(
        update_batch_id,
        f"{cdc_updates.num_rows:,}",
        "UPDATE",
        "_cdc_operation, _event_time",
    )
    summary.add_row(
        drift_batch_id,
        f"{schema_drift.num_rows:,}",
        "INSERT",
        "congestion_surcharge_v2",
    )
    console.print(summary)

    if dry_run:
        console.print("[yellow]Dry run complete. No rows were appended.[/yellow]")
    else:
        latest = DeltaTable(str(table_path))
        console.print(
            f"[bold green]Appended {cdc_updates.num_rows + schema_drift.num_rows:,} "
            f"rows to {table_path}.[/bold green]"
        )
        console.print(f"[bold]Delta table version:[/bold] {latest.version()}")

    return cdc_updates.num_rows, schema_drift.num_rows


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Append simulated CDC updates and schema drift rows to bronze Yellow Taxi "
            "Delta data."
        )
    )
    parser.add_argument(
        "--table-path",
        type=Path,
        default=DEFAULT_DELTA_TABLE,
        help="Bronze Delta table path.",
    )
    parser.add_argument(
        "--update-rows",
        type=int,
        default=1_000,
        help="Number of simulated UPDATE rows to append.",
    )
    parser.add_argument(
        "--drift-rows",
        type=int,
        default=200,
        help="Number of schema drift rows to append.",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Build the rows and print counts without appending to Delta.",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    if args.update_rows < 1:
        raise SystemExit("--update-rows must be at least 1")
    if args.drift_rows < 1:
        raise SystemExit("--drift-rows must be at least 1")

    simulate_cdc(
        table_path=args.table_path,
        update_rows=args.update_rows,
        drift_rows=args.drift_rows,
        dry_run=args.dry_run,
    )


if __name__ == "__main__":
    main()
