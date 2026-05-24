from pathlib import Path

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class LakehouseSettings(BaseSettings):
    """Runtime settings shared by ingestion and local serving."""

    duckdb_path: Path = Field(default=Path("warehouse/nyc_lakehouse.duckdb"))
    raw_schema: str = Field(default="raw")
    log_level: str = Field(default="INFO")

    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8")
