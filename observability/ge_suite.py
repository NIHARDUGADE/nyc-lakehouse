from __future__ import annotations

import argparse
import json
import sys
from dataclasses import dataclass
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

PROJECT_ROOT = Path(__file__).resolve().parents[1]
SCRIPT_DIR = Path(__file__).resolve().parent
if str(SCRIPT_DIR) in sys.path:
    sys.path.remove(str(SCRIPT_DIR))
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

import duckdb
import great_expectations as gx
import pandas as pd
from great_expectations.core.result_format import ResultFormat
from great_expectations.util import convert_to_json_serializable
from rich.console import Console
from rich.table import Table

OBSERVABILITY_DIR = PROJECT_ROOT / "observability"
DEFAULT_DUCKDB_PATH = PROJECT_ROOT / "data" / "lake" / "warehouse.duckdb"
REPORT_DIR = OBSERVABILITY_DIR / "reports"

TABLE_NAME = "silver.stg_yellow_trips"
SUITE_NAME = "silver_stg_yellow_trips_suite"
DATA_SOURCE_NAME = "duckdb_monthly_pandas"
DATA_ASSET_NAME = "silver_stg_yellow_trips_monthly"
BATCH_DEFINITION_NAME = "monthly_dataframe"
VALIDATION_DEFINITION_NAME = "silver_stg_yellow_trips_monthly_validation"

REQUIRED_COLUMNS = [
    "fare_amount",
    "tip_amount",
    "trip_distance",
    "PULocationID",
    "DOLocationID",
    "trip_duration_minutes",
    "passenger_count",
]

console = Console()


@dataclass(frozen=True)
class MonthlyBatch:
    year: int
    month: int
    row_count: int

    @property
    def label(self) -> str:
        return f"{self.year}-{self.month:02d}"

    @property
    def start_date(self) -> date:
        return date(self.year, self.month, 1)

    @property
    def end_date(self) -> date:
        if self.month == 12:
            return date(self.year + 1, 1, 1)
        return date(self.year, self.month + 1, 1)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Run Great Expectations checks for monthly silver Yellow Taxi batches."
    )
    parser.add_argument(
        "--duckdb-path",
        type=Path,
        default=DEFAULT_DUCKDB_PATH,
        help="Path to the DuckDB warehouse file.",
    )
    parser.add_argument("--year", type=int, help="Optional year filter for one or more batches.")
    parser.add_argument("--month", type=int, help="Optional month filter. Requires --year.")
    parser.add_argument(
        "--report-dir",
        type=Path,
        default=REPORT_DIR,
        help="Directory where validation JSON reports are written.",
    )
    return parser.parse_args()


def connect_duckdb(db_path: Path) -> duckdb.DuckDBPyConnection:
    if not db_path.exists():
        raise FileNotFoundError(f"DuckDB warehouse does not exist: {db_path}")
    return duckdb.connect(str(db_path), read_only=True)


def discover_monthly_batches(
    con: duckdb.DuckDBPyConnection,
    year: int | None = None,
    month: int | None = None,
) -> list[MonthlyBatch]:
    if month is not None and year is None:
        raise ValueError("--month requires --year")

    filters: list[str] = [
        "_source_file is not null",
        "regexp_matches(_source_file, 'yellow_tripdata_[0-9]{4}-[0-9]{2}\\.parquet')",
    ]
    params: list[int] = []
    if year is not None:
        filters.append("date_part('year', trip_date) = ?")
        params.append(year)
    if month is not None:
        filters.append("date_part('month', trip_date) = ?")
        params.append(month)

    rows = con.execute(
        f"""
        select
            cast(regexp_extract(_source_file, 'yellow_tripdata_([0-9]{{4}})-([0-9]{{2}})\\.parquet', 1) as integer)
                as batch_year,
            cast(regexp_extract(_source_file, 'yellow_tripdata_([0-9]{{4}})-([0-9]{{2}})\\.parquet', 2) as integer)
                as batch_month,
            count(*) as row_count
        from {TABLE_NAME}
        where {" and ".join(filters)}
        group by 1, 2
        order by 1, 2
        """,
        params,
    ).fetchall()

    return [
        MonthlyBatch(year=int(batch_year), month=int(batch_month), row_count=int(row_count))
        for batch_year, batch_month, row_count in rows
    ]


def load_monthly_batch(con: duckdb.DuckDBPyConnection, batch: MonthlyBatch) -> pd.DataFrame:
    column_list = ",\n            ".join(REQUIRED_COLUMNS)
    return con.execute(
        f"""
        select
            {column_list}
        from {TABLE_NAME}
        where _source_file like ?
        """,
        [f"%yellow_tripdata_{batch.label}.parquet"],
    ).fetch_df()


def build_expectation_suite(context: gx.DataContext) -> gx.ExpectationSuite:
    suite = gx.ExpectationSuite(
        name=SUITE_NAME,
        notes=(
            "Monthly data quality checks for the silver stg_yellow_trips model. "
            "The row-count expectation is evaluated per monthly batch."
        ),
    )

    suite.add_expectation(
        gx.expectations.ExpectTableRowCountToBeBetween(
            min_value=500_000,
            strict_min=True,
            description="Each monthly batch must contain more than 500k trips.",
        )
    )
    suite.add_expectation(
        gx.expectations.ExpectColumnQuantileValuesToBeBetween(
            column="fare_amount",
            quantile_ranges={"quantiles": [0.99], "value_ranges": [[None, 299.999999]]},
            description="The 99th percentile fare must be less than 300 USD.",
        )
    )
    suite.add_expectation(
        gx.expectations.ExpectColumnValuesToBeBetween(
            column="tip_amount",
            min_value=0,
            max_value=500,
            description="Tip amount must stay within the silver operational range.",
        )
    )
    suite.add_expectation(
        gx.expectations.ExpectColumnValuesToBeBetween(
            column="trip_distance",
            min_value=0,
            max_value=100,
            description="Trip distance must stay within the silver operational range.",
        )
    )
    suite.add_expectation(
        gx.expectations.ExpectColumnValuesToNotBeNull(
            column="PULocationID",
            description="Pickup location IDs must not be null.",
        )
    )
    suite.add_expectation(
        gx.expectations.ExpectColumnValuesToNotBeNull(
            column="DOLocationID",
            description="Dropoff location IDs must not be null.",
        )
    )
    suite.add_expectation(
        gx.expectations.ExpectColumnMeanToBeBetween(
            column="trip_duration_minutes",
            min_value=8,
            max_value=25,
            description="Mean trip duration should stay between 8 and 25 minutes.",
        )
    )
    suite.add_expectation(
        gx.expectations.ExpectColumnValuesToBeInSet(
            column="passenger_count",
            value_set=[1, 2, 3, 4, 5, 6],
            description="Passenger count must be one of the standard TLC passenger values.",
        )
    )

    saved_suite = context.suites.add_or_update(suite)
    saved_suite.save()
    return saved_suite


def build_validation_definition(
    context: gx.DataContext,
    suite: gx.ExpectationSuite,
) -> gx.ValidationDefinition:
    data_source = context.data_sources.add_or_update_pandas(name=DATA_SOURCE_NAME)
    try:
        data_source.delete_asset(DATA_ASSET_NAME)
    except LookupError:
        pass

    data_asset = data_source.add_dataframe_asset(name=DATA_ASSET_NAME)
    batch_definition = data_asset.add_batch_definition_whole_dataframe(name=BATCH_DEFINITION_NAME)
    validation_definition = gx.ValidationDefinition(
        name=VALIDATION_DEFINITION_NAME,
        data=batch_definition,
        suite=suite,
    )
    return context.validation_definitions.add_or_update(validation_definition)


def run_validations(
    con: duckdb.DuckDBPyConnection,
    validation_definition: gx.ValidationDefinition,
    batches: list[MonthlyBatch],
) -> list[dict[str, Any]]:
    results: list[dict[str, Any]] = []
    summary_table = Table(title="Great Expectations Monthly Validation")
    summary_table.add_column("Batch")
    summary_table.add_column("Rows", justify="right")
    summary_table.add_column("Success")
    summary_table.add_column("Expectations", justify="right")

    for batch in batches:
        console.print(f"Loading {TABLE_NAME} batch {batch.label} from DuckDB...")
        frame = load_monthly_batch(con, batch)
        validation_result = validation_definition.run(
            batch_parameters={"dataframe": frame},
            result_format=ResultFormat.SUMMARY,
        )
        result_json = convert_to_json_serializable(validation_result.to_json_dict())
        result_json["batch"] = {
            "year": batch.year,
            "month": batch.month,
            "label": batch.label,
            "duckdb_row_count": batch.row_count,
            "dataframe_row_count": int(len(frame)),
            "start_date": batch.start_date.isoformat(),
            "end_date": batch.end_date.isoformat(),
        }
        results.append(result_json)

        stats = result_json.get("statistics", {})
        summary_table.add_row(
            batch.label,
            f"{len(frame):,}",
            "PASS" if validation_result.success else "FAIL",
            f"{stats.get('successful_expectations', 0)}/{stats.get('evaluated_expectations', 0)}",
        )
        del frame

    console.print(summary_table)
    return results


def write_report(report_dir: Path, report: dict[str, Any]) -> Path:
    report_dir.mkdir(parents=True, exist_ok=True)
    timestamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
    report_path = report_dir / f"yellow_trips_silver_validation_{timestamp}.json"
    report_path.write_text(json.dumps(report, indent=2), encoding="utf-8")
    return report_path


def build_report(
    *,
    db_path: Path,
    batches: list[MonthlyBatch],
    validation_results: list[dict[str, Any]],
) -> dict[str, Any]:
    return {
        "generated_at": datetime.now(UTC).isoformat(),
        "suite_name": SUITE_NAME,
        "validation_definition_name": VALIDATION_DEFINITION_NAME,
        "duckdb_path": str(db_path),
        "table": TABLE_NAME,
        "batch_count": len(batches),
        "success": all(result.get("success") is True for result in validation_results),
        "results": validation_results,
    }


def build_error_report(db_path: Path, error: Exception) -> dict[str, Any]:
    return {
        "generated_at": datetime.now(UTC).isoformat(),
        "suite_name": SUITE_NAME,
        "duckdb_path": str(db_path),
        "table": TABLE_NAME,
        "success": False,
        "error": {
            "type": type(error).__name__,
            "message": str(error),
        },
        "hint": "Run `dbt run --select stg_yellow_trips --profiles-dir dbt_project` before validation.",
    }


def main() -> int:
    args = parse_args()
    db_path = args.duckdb_path.resolve()
    report_dir = args.report_dir.resolve()

    try:
        with connect_duckdb(db_path) as con:
            batches = discover_monthly_batches(con, year=args.year, month=args.month)
            if not batches:
                raise RuntimeError(f"No monthly batches found in {TABLE_NAME}.")

            context = gx.get_context(mode="file", project_root_dir=str(OBSERVABILITY_DIR))
            suite = build_expectation_suite(context)
            validation_definition = build_validation_definition(context, suite)
            validation_results = run_validations(con, validation_definition, batches)
            report = build_report(
                db_path=db_path,
                batches=batches,
                validation_results=validation_results,
            )
            report_path = write_report(report_dir, report)
            console.print(f"Validation report written to {report_path}")
            return 0 if report["success"] else 1
    except Exception as exc:
        report = build_error_report(db_path, exc)
        report_path = write_report(report_dir, report)
        console.print(f"[red]Validation failed before suite execution:[/] {exc}")
        console.print(f"Failure report written to {report_path}")
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
