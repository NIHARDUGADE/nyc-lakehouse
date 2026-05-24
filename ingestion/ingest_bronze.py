from __future__ import annotations

import argparse
import inspect
import sys
from pathlib import Path
from uuid import uuid4

import duckdb
from deltalake import write_deltalake
from rich.console import Console
from rich.table import Table

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from observability.audit_logger import audit_run  # noqa: E402

EXPECTED_COLUMNS = (
    "tpep_pickup_datetime",
    "tpep_dropoff_datetime",
    "passenger_count",
    "trip_distance",
    "fare_amount",
    "tip_amount",
    "PULocationID",
    "DOLocationID",
)
DEFAULT_SOURCE_ROOT = Path("data/raw/yellow")
DEFAULT_DELTA_TABLE = Path("data/lake/bronze/yellow_trips")

console = Console()
WRITE_DELTALAKE_PARAMETERS = set(inspect.signature(write_deltalake).parameters)


def discover_parquet_files(source_root: Path) -> list[Path]:
    return sorted(source_root.glob("*/*.parquet"))


def read_parquet_columns(connection: duckdb.DuckDBPyConnection, path: Path) -> list[str]:
    cursor = connection.execute("select * from read_parquet(?) limit 0", [str(path)])
    return [column[0] for column in cursor.description]


def validate_schema(columns: list[str], path: Path) -> tuple[bool, list[str]]:
    available = set(columns)
    missing = [column for column in EXPECTED_COLUMNS if column not in available]
    if missing:
        console.print(
            f"[red]Schema mismatch[/red] {path}: missing required columns "
            f"{', '.join(missing)}"
        )
        return False, missing
    return True, []


def read_bronze_batch(
    connection: duckdb.DuckDBPyConnection,
    path: Path,
    batch_id: str,
):
    return connection.execute(
        """
        select
            cast(tpep_pickup_datetime as timestamp) as tpep_pickup_datetime,
            cast(tpep_dropoff_datetime as timestamp) as tpep_dropoff_datetime,
            cast(passenger_count as double) as passenger_count,
            cast(trip_distance as double) as trip_distance,
            cast(fare_amount as double) as fare_amount,
            cast(tip_amount as double) as tip_amount,
            cast(PULocationID as integer) as PULocationID,
            cast(DOLocationID as integer) as DOLocationID,
            row_number() over () as _source_row_number,
            current_timestamp as _ingested_at,
            ? as _source_file,
            ? as _batch_id
        from read_parquet(?)
        """,
        [path.name, batch_id, str(path)],
    ).to_arrow_table()


def write_delta_table(table_path: Path, arrow_table, mode: str, overwrite_schema: bool) -> None:
    table_path.parent.mkdir(parents=True, exist_ok=True)

    if "overwrite_schema" in WRITE_DELTALAKE_PARAMETERS:
        write_deltalake(
            str(table_path),
            arrow_table,
            mode=mode,
            overwrite_schema=overwrite_schema,
        )
        return

    kwargs: dict[str, str] = {"mode": mode}
    if overwrite_schema:
        kwargs["schema_mode"] = "overwrite"
    write_deltalake(str(table_path), arrow_table, **kwargs)


@audit_run(function_name="ingest_bronze")
def ingest_bronze(source_root: Path, table_path: Path) -> int:
    parquet_files = discover_parquet_files(source_root)
    if not parquet_files:
        console.print(f"[yellow]No parquet files found under {source_root}[/yellow]")
        return 0

    batch_id = str(uuid4())
    total_rows = 0
    valid_files = 0
    skipped_files = 0
    write_mode = "overwrite"

    summary = Table(title="Bronze ingestion")
    summary.add_column("File")
    summary.add_column("Rows", justify="right")
    summary.add_column("Status")

    with duckdb.connect(":memory:") as connection:
        for parquet_file in parquet_files:
            columns = read_parquet_columns(connection, parquet_file)
            is_valid, _ = validate_schema(columns, parquet_file)
            if not is_valid:
                skipped_files += 1
                summary.add_row(str(parquet_file), "0", "[red]schema mismatch[/red]")
                continue

            batch = read_bronze_batch(connection, parquet_file, batch_id)
            row_count = batch.num_rows
            write_delta_table(
                table_path=table_path,
                arrow_table=batch,
                mode=write_mode,
                overwrite_schema=write_mode == "overwrite",
            )

            total_rows += row_count
            valid_files += 1
            write_mode = "append"
            summary.add_row(str(parquet_file), f"{row_count:,}", "[green]written[/green]")

    console.print(summary)
    console.print(f"[bold]Batch ID:[/bold] {batch_id}")
    console.print(f"[bold green]Wrote {total_rows:,} rows from {valid_files} files.[/bold green]")
    if skipped_files:
        console.print(f"[bold yellow]Skipped {skipped_files} files with schema mismatches.[/bold yellow]")

    return total_rows


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Ingest downloaded NYC Yellow Taxi parquet files into a Delta bronze table."
    )
    parser.add_argument(
        "--source-root",
        type=Path,
        default=DEFAULT_SOURCE_ROOT,
        help="Root containing downloaded year/month parquet files.",
    )
    parser.add_argument(
        "--table-path",
        type=Path,
        default=DEFAULT_DELTA_TABLE,
        help="Delta table output path.",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    ingest_bronze(source_root=args.source_root, table_path=args.table_path)


if __name__ == "__main__":
    main()
