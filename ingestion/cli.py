from pathlib import Path

import typer
from rich.console import Console

from ingestion.config import LakehouseSettings
from ingestion.load import load_parquet_to_duckdb
from observability.logging import configure_logging

app = typer.Typer(no_args_is_help=True)
console = Console()


@app.command("load-parquet")
def load_parquet(
    path_glob: str = typer.Argument(..., help="Parquet path or glob to load."),
    table: str = typer.Option("trips", "--table", "-t", help="Destination raw table name."),
    duckdb_path: Path | None = typer.Option(None, help="Override DUCKDB_PATH."),
) -> None:
    """Load parquet files into the configured raw DuckDB schema."""

    settings = LakehouseSettings()
    if duckdb_path is not None:
        settings.duckdb_path = duckdb_path

    configure_logging(settings.log_level)
    rows = load_parquet_to_duckdb(path_glob, table, settings)
    console.print(f"Loaded {rows:,} rows into {settings.raw_schema}.{table}")
