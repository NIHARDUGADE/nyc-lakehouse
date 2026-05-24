from __future__ import annotations

import argparse
import sys
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
SCRIPT_DIR = Path(__file__).resolve().parent
if str(SCRIPT_DIR) in sys.path:
    sys.path.remove(str(SCRIPT_DIR))
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

import duckdb
from rich.console import Console
from rich.table import Table

DEFAULT_DUCKDB_PATH = PROJECT_ROOT / "data" / "lake" / "warehouse.duckdb"
SOURCE_TABLE = "gold.fct_daily_revenue"
ANOMALIES_TABLE = "anomalies"
METRIC_NAME = "total_revenue"
ROLLING_WINDOW_DAYS = 30
Z_SCORE_THRESHOLD = 5.0
MIN_BASELINE_DAYS = 14
MIN_TRIP_COUNT = 10

console = Console()


@dataclass(frozen=True)
class Anomaly:
    trip_date: str
    zone: int
    metric: str
    value: float
    z_score: float
    direction: str
    rolling_mean: float
    rolling_stddev: float
    baseline_days: int
    trip_count: int
    average_fare_amount: float


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Detect revenue anomalies from gold.fct_daily_revenue in DuckDB."
    )
    parser.add_argument(
        "--duckdb-path",
        type=Path,
        default=DEFAULT_DUCKDB_PATH,
        help="Path to the DuckDB warehouse file.",
    )
    parser.add_argument(
        "--threshold",
        type=float,
        default=Z_SCORE_THRESHOLD,
        help="Absolute z-score threshold used to flag anomalies.",
    )
    parser.add_argument(
        "--window-days",
        type=int,
        default=ROLLING_WINDOW_DAYS,
        help="Number of trailing days used for the rolling mean and standard deviation.",
    )
    parser.add_argument(
        "--replace",
        action="store_true",
        help="Replace the anomalies table contents instead of appending this run.",
    )
    parser.add_argument(
        "--min-baseline-days",
        type=int,
        default=MIN_BASELINE_DAYS,
        help="Minimum prior zone-days required before a day can be flagged.",
    )
    parser.add_argument(
        "--min-trip-count",
        type=int,
        default=MIN_TRIP_COUNT,
        help="Minimum trip count for a zone-day to be eligible for anomaly alerts.",
    )
    parser.add_argument(
        "--alert-limit",
        type=int,
        default=25,
        help="Maximum number of anomalies to print in the terminal alert.",
    )
    return parser.parse_args()


def connect_duckdb(db_path: Path) -> duckdb.DuckDBPyConnection:
    if not db_path.exists():
        raise FileNotFoundError(f"DuckDB warehouse does not exist: {db_path}")
    return duckdb.connect(str(db_path))


def ensure_source_table_exists(con: duckdb.DuckDBPyConnection) -> None:
    exists = con.execute(
        """
        select count(*)
        from information_schema.tables
        where table_schema = 'gold'
          and table_name = 'fct_daily_revenue'
        """
    ).fetchone()[0]
    if not exists:
        raise RuntimeError(
            f"{SOURCE_TABLE} does not exist. Run `dbt run --select fct_daily_revenue --profiles-dir dbt_project` first."
        )


def create_anomalies_table(con: duckdb.DuckDBPyConnection, replace: bool = False) -> None:
    if replace:
        con.execute(f"drop table if exists {ANOMALIES_TABLE}")

    con.execute(
        f"""
        create table if not exists {ANOMALIES_TABLE} (
            detected_at timestamp,
            trip_date date,
            zone integer,
            metric varchar,
            value double,
            z_score double,
            direction varchar,
            rolling_mean double,
            rolling_stddev double,
            baseline_days integer,
            trip_count integer,
            average_fare_amount double
        )
        """
    )
    expected_columns = {
        "trip_date": "date",
        "direction": "varchar",
        "rolling_mean": "double",
        "rolling_stddev": "double",
        "baseline_days": "integer",
        "trip_count": "integer",
        "average_fare_amount": "double",
    }
    existing_columns = {
        row[0]
        for row in con.execute(
            """
            select column_name
            from information_schema.columns
            where table_schema = 'main'
              and table_name = ?
            """,
            [ANOMALIES_TABLE],
        ).fetchall()
    }
    for column_name, column_type in expected_columns.items():
        if column_name not in existing_columns:
            con.execute(f"alter table {ANOMALIES_TABLE} add column {column_name} {column_type}")


def detect_anomalies(
    con: duckdb.DuckDBPyConnection,
    *,
    detected_at: datetime,
    window_days: int,
    threshold: float,
    min_baseline_days: int,
    min_trip_count: int,
) -> list[Anomaly]:
    if window_days < 1:
        raise ValueError("--window-days must be at least 1")
    if threshold <= 0:
        raise ValueError("--threshold must be greater than 0")
    if min_baseline_days < 2:
        raise ValueError("--min-baseline-days must be at least 2")
    if min_trip_count < 1:
        raise ValueError("--min-trip-count must be at least 1")

    rows = con.execute(
        f"""
        with revenue as (
            select
                cast(trip_date as date) as trip_date,
                cast(pickup_zone_id as integer) as zone,
                cast(total_revenue_amount as double) as value,
                cast(trip_count as integer) as trip_count,
                cast(average_fare_amount as double) as average_fare_amount
            from {SOURCE_TABLE}
            where total_revenue_amount is not null
        ),

        scored as (
            select
                trip_date,
                zone,
                value,
                avg(value) over (
                    partition by zone
                    order by trip_date
                    range between interval ({window_days}) day preceding and interval 1 day preceding
                ) as rolling_mean,
                stddev_samp(value) over (
                    partition by zone
                    order by trip_date
                    range between interval ({window_days}) day preceding and interval 1 day preceding
                ) as rolling_stddev,
                count(*) over (
                    partition by zone
                    order by trip_date
                    range between interval ({window_days}) day preceding and interval 1 day preceding
                ) as baseline_days,
                trip_count,
                average_fare_amount
            from revenue
        ),

        anomalies as (
            select
                ?::timestamp as detected_at,
                trip_date,
                zone,
                '{METRIC_NAME}' as metric,
                value,
                round((value - rolling_mean) / nullif(rolling_stddev, 0), 4) as z_score,
                case
                    when value > rolling_mean then 'HIGH'
                    else 'LOW'
                end as direction,
                round(rolling_mean, 4) as rolling_mean,
                round(rolling_stddev, 4) as rolling_stddev,
                baseline_days,
                trip_count,
                round(average_fare_amount, 4) as average_fare_amount
            from scored
            where rolling_stddev is not null
              and rolling_stddev > 0
              and baseline_days >= ?
              and trip_count >= ?
              and abs((value - rolling_mean) / rolling_stddev) > ?
        )

        insert into {ANOMALIES_TABLE} (
            detected_at,
            trip_date,
            zone,
            metric,
            value,
            z_score,
            direction,
            rolling_mean,
            rolling_stddev,
            baseline_days,
            trip_count,
            average_fare_amount
        )
        select
            detected_at,
            trip_date,
            zone,
            metric,
            value,
            z_score,
            direction,
            rolling_mean,
            rolling_stddev,
            baseline_days,
            trip_count,
            average_fare_amount
        from anomalies
        returning
            trip_date,
            zone,
            metric,
            value,
            z_score,
            direction,
            rolling_mean,
            rolling_stddev,
            baseline_days,
            trip_count,
            average_fare_amount
        """,
        [detected_at, min_baseline_days, min_trip_count, threshold],
    ).fetchall()

    return [
        Anomaly(
            trip_date=str(trip_date),
            zone=int(zone),
            metric=str(metric),
            value=float(value),
            z_score=float(z_score),
            direction=str(direction),
            rolling_mean=float(rolling_mean),
            rolling_stddev=float(rolling_stddev),
            baseline_days=int(baseline_days),
            trip_count=int(trip_count),
            average_fare_amount=float(average_fare_amount),
        )
        for (
            trip_date,
            zone,
            metric,
            value,
            z_score,
            direction,
            rolling_mean,
            rolling_stddev,
            baseline_days,
            trip_count,
            average_fare_amount,
        ) in rows
    ]


def print_alert(
    anomalies: list[Anomaly],
    *,
    detected_at: datetime,
    threshold: float,
    alert_limit: int,
) -> None:
    if not anomalies:
        console.print(
            f"[green]No revenue anomalies detected[/] at {detected_at.isoformat()} "
            f"using |z| > {threshold:.2f}."
        )
        return

    table = Table(title=f"Revenue Anomaly Alert ({detected_at.isoformat()})")
    table.add_column("Date")
    table.add_column("Zone", justify="right")
    table.add_column("Metric")
    table.add_column("Value", justify="right")
    table.add_column("Z-Score", justify="right")
    table.add_column("Direction")
    table.add_column("Trips", justify="right")
    table.add_column("Baseline", justify="right")

    sorted_anomalies = sorted(anomalies, key=lambda item: abs(item.z_score), reverse=True)
    displayed_anomalies = sorted_anomalies[: max(alert_limit, 0)]

    for anomaly in displayed_anomalies:
        style = "red" if anomaly.z_score > 0 else "yellow"
        table.add_row(
            anomaly.trip_date,
            str(anomaly.zone),
            anomaly.metric,
            f"{anomaly.value:,.2f}",
            f"{anomaly.z_score:,.2f}",
            f"[{style}]{anomaly.direction}[/]",
            f"{anomaly.trip_count:,}",
            f"{anomaly.rolling_mean:,.2f}",
        )

    console.print(f"[bold red]{len(anomalies)} anomaly rows detected.[/]")
    if len(anomalies) > len(displayed_anomalies):
        console.print(
            f"Showing top {len(displayed_anomalies)} by absolute z-score; "
            f"all {len(anomalies)} rows were written to DuckDB."
        )
    console.print(table)


def main() -> int:
    args = parse_args()
    db_path = args.duckdb_path.resolve()
    detected_at = datetime.now(UTC)

    try:
        with connect_duckdb(db_path) as con:
            ensure_source_table_exists(con)
            create_anomalies_table(con, replace=args.replace)
            anomalies = detect_anomalies(
                con,
                detected_at=detected_at,
                window_days=args.window_days,
                threshold=args.threshold,
                min_baseline_days=args.min_baseline_days,
                min_trip_count=args.min_trip_count,
            )
            print_alert(
                anomalies,
                detected_at=detected_at,
                threshold=args.threshold,
                alert_limit=args.alert_limit,
            )
            console.print(f"Saved anomalies to DuckDB table `{ANOMALIES_TABLE}` in {db_path}.")
            return 0
    except Exception as exc:
        console.print(f"[red]Anomaly detection failed:[/] {exc}")
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
