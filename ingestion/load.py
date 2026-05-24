from pathlib import Path
import re

import duckdb

from ingestion.config import LakehouseSettings

_IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def _quote_identifier(value: str) -> str:
    if not _IDENTIFIER.fullmatch(value):
        raise ValueError(f"Invalid DuckDB identifier: {value!r}")
    return f'"{value}"'


def load_parquet_to_duckdb(
    path_glob: str | Path,
    table_name: str,
    settings: LakehouseSettings | None = None,
) -> int:
    """Load one or more parquet files into a raw DuckDB table."""

    runtime = settings or LakehouseSettings()
    runtime.duckdb_path.parent.mkdir(parents=True, exist_ok=True)

    schema = _quote_identifier(runtime.raw_schema)
    table = _quote_identifier(table_name)

    with duckdb.connect(str(runtime.duckdb_path)) as connection:
        connection.execute(f"create schema if not exists {schema}")
        connection.execute(
            f"""
            create or replace table {schema}.{table} as
            select * from read_parquet(?)
            """,
            [str(path_glob)],
        )
        row_count = connection.execute(f"select count(*) from {schema}.{table}").fetchone()[0]

    return int(row_count)
