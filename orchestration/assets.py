from dagster import AssetExecutionContext, Field, asset

from ingestion.config import LakehouseSettings
from ingestion.load import load_parquet_to_duckdb


@asset(
    group_name="ingestion",
    config_schema={"path_glob": Field(str, default_value="data/raw/trips/*.parquet")},
)
def raw_trips(context: AssetExecutionContext) -> int:
    settings = LakehouseSettings()
    parquet_glob = context.op_config["path_glob"]
    row_count = load_parquet_to_duckdb(parquet_glob, "trips", settings)
    context.log.info("Loaded raw trips", extra={"row_count": row_count})
    return row_count
