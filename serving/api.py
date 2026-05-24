from pathlib import Path

import duckdb
from fastapi import FastAPI
from pydantic import BaseModel

from ingestion.config import LakehouseSettings

app = FastAPI(title="NYC Lakehouse Serving API")


class DailyTripMetric(BaseModel):
    service_date: str
    trip_count: int
    passenger_count: int | None
    trip_distance: float | None
    fare_amount: float | None
    total_amount: float | None


@app.get("/health")
def health() -> dict[str, str]:
    settings = LakehouseSettings()
    status = "ready" if Path(settings.duckdb_path).exists() else "missing_database"
    return {"status": status}


@app.get("/daily-trip-metrics", response_model=list[DailyTripMetric])
def daily_trip_metrics(limit: int = 30) -> list[DailyTripMetric]:
    settings = LakehouseSettings()
    with duckdb.connect(str(settings.duckdb_path), read_only=True) as connection:
        rows = connection.execute(
            """
            select
                service_date::varchar as service_date,
                trip_count,
                passenger_count,
                trip_distance,
                fare_amount,
                total_amount
            from marts.fct_daily_trip_metrics
            order by service_date desc
            limit ?
            """,
            [limit],
        ).fetchall()

    return [
        DailyTripMetric(
            service_date=row[0],
            trip_count=row[1],
            passenger_count=row[2],
            trip_distance=row[3],
            fare_amount=row[4],
            total_amount=row[5],
        )
        for row in rows
    ]
