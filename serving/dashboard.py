from __future__ import annotations

import io
import json
import zipfile
from datetime import date, timedelta
from pathlib import Path
from typing import Any
from urllib.error import URLError
from urllib.request import urlopen

import duckdb
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

PROJECT_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_DUCKDB_PATH = PROJECT_ROOT / "data" / "lake" / "warehouse.duckdb"
DEFAULT_ZONE_SHAPEFILE = PROJECT_ROOT / "data" / "external" / "tlc_zones" / "taxi_zones.shp"
TLC_ZONE_SHAPEFILE_URL = "https://d37ci6vzurychx.cloudfront.net/misc/taxi_zones.zip"
ZONE_SHAPEFILE_SUFFIXES = (".shp", ".shx", ".dbf", ".prj")

REVENUE_TABLE = "gold.fct_daily_revenue"
SILVER_TABLE = "silver.stg_yellow_trips"
ANOMALIES_TABLE = "main.anomalies"


st.set_page_config(
    page_title="NYC Lakehouse Dashboard",
    page_icon="NYC",
    layout="wide",
)


@st.cache_data(ttl=300, show_spinner=False)
def run_duckdb_query(db_path: str, sql: str, params: tuple[Any, ...] = ()) -> pd.DataFrame:
    with duckdb.connect(db_path, read_only=True) as connection:
        return connection.execute(sql, list(params)).fetch_df()


@st.cache_data(ttl=300, show_spinner=False)
def table_exists(db_path: str, table_name: str) -> bool:
    schema_name, relation_name = table_name.split(".", maxsplit=1)
    result = run_duckdb_query(
        db_path,
        """
        select count(*) as table_count
        from information_schema.tables
        where table_schema = ?
          and table_name = ?
        """,
        (schema_name, relation_name),
    )
    return int(result.loc[0, "table_count"]) > 0


@st.cache_data(ttl=300, show_spinner=False)
def load_zone_shapes(shapefile_path: str) -> tuple[dict[str, Any] | None, pd.DataFrame, str | None]:
    path = Path(shapefile_path)
    missing_files = [path.with_suffix(suffix) for suffix in ZONE_SHAPEFILE_SUFFIXES if not path.with_suffix(suffix).exists()]
    if missing_files:
        download_error = download_zone_shapefile(path)
        if download_error:
            return None, pd.DataFrame(), download_error

    try:
        import geopandas as gpd
    except ImportError:
        return None, pd.DataFrame(), "Install geopandas to render the TLC zone choropleth."

    zone_shapes = gpd.read_file(path)
    if zone_shapes.empty:
        return None, pd.DataFrame(), f"TLC zone shapefile is empty: {path}"

    location_column = find_column(
        zone_shapes.columns,
        ["LocationID", "location_id", "locationid", "zone_id", "OBJECTID"],
    )
    if location_column is None:
        return None, pd.DataFrame(), "Could not find a zone identifier column in the shapefile."

    zone_column = find_column(zone_shapes.columns, ["zone", "Zone", "zone_name", "name"])
    borough_column = find_column(zone_shapes.columns, ["borough", "Borough"])

    zone_shapes = zone_shapes.to_crs(epsg=4326)
    zone_shapes["zone_id"] = zone_shapes[location_column].astype(int).astype(str)
    zone_shapes["zone_name"] = (
        zone_shapes[zone_column].astype(str) if zone_column else "Zone " + zone_shapes["zone_id"]
    )
    zone_shapes["borough"] = (
        zone_shapes[borough_column].astype(str) if borough_column else "Unknown"
    )

    geojson = json.loads(zone_shapes[["zone_id", "zone_name", "borough", "geometry"]].to_json())
    zone_lookup = zone_shapes[["zone_id", "zone_name", "borough"]].copy()
    zone_lookup["zone_id_int"] = zone_lookup["zone_id"].astype(int)
    return geojson, zone_lookup, None


def download_zone_shapefile(shapefile_path: Path) -> str | None:
    shapefile_path.parent.mkdir(parents=True, exist_ok=True)

    try:
        with urlopen(TLC_ZONE_SHAPEFILE_URL, timeout=30) as response:
            archive_bytes = response.read()
    except (OSError, URLError) as exc:
        return (
            f"TLC zone shapefile was not found at {shapefile_path}. "
            f"Automatic download from {TLC_ZONE_SHAPEFILE_URL} failed: {exc}"
        )

    try:
        with zipfile.ZipFile(io.BytesIO(archive_bytes)) as archive:
            for member in archive.infolist():
                member_path = Path(member.filename)
                if member.is_dir() or member_path.suffix.lower() not in ZONE_SHAPEFILE_SUFFIXES:
                    continue

                filename = member_path.name
                if not filename.lower().startswith("taxi_zones."):
                    continue

                target = shapefile_path.parent / filename
                target.write_bytes(archive.read(member))
    except (OSError, zipfile.BadZipFile) as exc:
        return f"Could not extract TLC zone shapefile archive: {exc}"

    missing_files = [
        shapefile_path.with_suffix(suffix)
        for suffix in ZONE_SHAPEFILE_SUFFIXES
        if not shapefile_path.with_suffix(suffix).exists()
    ]
    if missing_files:
        missing_names = ", ".join(path.name for path in missing_files)
        return f"TLC zone shapefile archive did not contain expected files: {missing_names}"

    return None


def find_column(columns: pd.Index, candidates: list[str]) -> str | None:
    lower_lookup = {str(column).lower(): str(column) for column in columns}
    for candidate in candidates:
        if candidate.lower() in lower_lookup:
            return lower_lookup[candidate.lower()]
    return None


def zone_filter(column_name: str, zones: tuple[int, ...]) -> tuple[str, tuple[int, ...]]:
    if not zones:
        return "", ()
    placeholders = ", ".join("?" for _ in zones)
    return f" and {column_name} in ({placeholders})", zones


def format_money(value: float | None) -> str:
    if value is None or pd.isna(value):
        return "n/a"
    abs_value = abs(float(value))
    if abs_value >= 1_000_000_000:
        return f"${value / 1_000_000_000:,.2f}B"
    if abs_value >= 1_000_000:
        return f"${value / 1_000_000:,.2f}M"
    if abs_value >= 1_000:
        return f"${value / 1_000:,.2f}K"
    return f"${value:,.2f}"


def format_number(value: float | int | None) -> str:
    if value is None or pd.isna(value):
        return "n/a"
    return f"{value:,.0f}"


def format_decimal(value: float | None, suffix: str = "") -> str:
    if value is None or pd.isna(value):
        return "n/a"
    return f"{value:,.2f}{suffix}"


def percent_change(current: float | None, previous: float | None) -> float | None:
    if current is None or previous in (None, 0) or pd.isna(current) or pd.isna(previous):
        return None
    return 100.0 * (float(current) - float(previous)) / abs(float(previous))


def format_delta(change: float | None) -> str | None:
    if change is None:
        return None
    return f"{change:+.1f}% vs prior period"


def date_bounds(db_path: str) -> tuple[date, date]:
    result = run_duckdb_query(
        db_path,
        f"""
        select
            min(trip_date)::date as min_date,
            max(trip_date)::date as max_date
        from {REVENUE_TABLE}
        """,
    )
    min_date = result.loc[0, "min_date"]
    max_date = result.loc[0, "max_date"]
    if pd.isna(min_date) or pd.isna(max_date):
        raise RuntimeError(f"{REVENUE_TABLE} has no rows.")
    return pd.Timestamp(min_date).date(), pd.Timestamp(max_date).date()


def zone_options(db_path: str) -> list[int]:
    result = run_duckdb_query(
        db_path,
        f"""
        select distinct cast(pickup_zone_id as integer) as zone_id
        from {REVENUE_TABLE}
        where pickup_zone_id is not null
        order by 1
        """,
    )
    return [int(zone_id) for zone_id in result["zone_id"].tolist()]


def period_bounds(start_date: date, end_date: date) -> tuple[date, date]:
    days = (end_date - start_date).days + 1
    previous_end = start_date - timedelta(days=1)
    previous_start = previous_end - timedelta(days=days - 1)
    return previous_start, previous_end


def revenue_kpis(db_path: str, start_date: date, end_date: date, zones: tuple[int, ...]) -> dict[str, float]:
    zone_sql, zone_params = zone_filter("pickup_zone_id", zones)
    result = run_duckdb_query(
        db_path,
        f"""
        select
            coalesce(sum(trip_count), 0) as total_trips,
            coalesce(sum(total_revenue_amount), 0) as total_revenue,
            sum(total_fare_amount) / nullif(sum(trip_count), 0) as avg_fare
        from {REVENUE_TABLE}
        where trip_date between ? and ?
        {zone_sql}
        """,
        (start_date, end_date, *zone_params),
    )
    row = result.iloc[0].to_dict()
    return {
        "total_trips": float(row["total_trips"] or 0),
        "total_revenue": float(row["total_revenue"] or 0),
        "avg_fare": float(row["avg_fare"]) if pd.notna(row["avg_fare"]) else 0.0,
    }


def duration_kpi(db_path: str, start_date: date, end_date: date, zones: tuple[int, ...]) -> float | None:
    if not table_exists(db_path, SILVER_TABLE):
        return None

    zone_sql, zone_params = zone_filter("PULocationID", zones)
    result = run_duckdb_query(
        db_path,
        f"""
        select avg(trip_duration_minutes) as avg_duration
        from {SILVER_TABLE}
        where trip_date between ? and ?
        {zone_sql}
        """,
        (start_date, end_date, *zone_params),
    )
    value = result.loc[0, "avg_duration"]
    return float(value) if pd.notna(value) else None


def kpi_values(db_path: str, start_date: date, end_date: date, zones: tuple[int, ...]) -> pd.DataFrame:
    previous_start, previous_end = period_bounds(start_date, end_date)
    current = revenue_kpis(db_path, start_date, end_date, zones)
    previous = revenue_kpis(db_path, previous_start, previous_end, zones)
    current["avg_duration"] = duration_kpi(db_path, start_date, end_date, zones)
    previous["avg_duration"] = duration_kpi(db_path, previous_start, previous_end, zones)

    rows = []
    for metric_name in ("total_trips", "total_revenue", "avg_fare", "avg_duration"):
        rows.append(
            {
                "metric": metric_name,
                "current": current.get(metric_name),
                "previous": previous.get(metric_name),
                "change_pct": percent_change(current.get(metric_name), previous.get(metric_name)),
            }
        )
    return pd.DataFrame(rows)


def demand_by_zone(db_path: str, start_date: date, end_date: date, zones: tuple[int, ...]) -> pd.DataFrame:
    zone_sql, zone_params = zone_filter("pickup_zone_id", zones)
    return run_duckdb_query(
        db_path,
        f"""
        select
            cast(pickup_zone_id as integer) as zone_id,
            sum(trip_count) as trip_count,
            round(sum(total_revenue_amount), 2) as total_revenue,
            round(sum(total_revenue_amount) / nullif(sum(trip_count), 0), 2) as revenue_per_trip
        from {REVENUE_TABLE}
        where trip_date between ? and ?
        {zone_sql}
        group by 1
        order by trip_count desc
        """,
        (start_date, end_date, *zone_params),
    )


def revenue_timeseries(
    db_path: str,
    start_date: date,
    end_date: date,
    zones: tuple[int, ...],
) -> pd.DataFrame:
    zone_sql, zone_params = zone_filter("pickup_zone_id", zones)
    return run_duckdb_query(
        db_path,
        f"""
        select
            trip_date,
            round(sum(total_revenue_amount), 2) as total_revenue,
            sum(trip_count) as trip_count
        from {REVENUE_TABLE}
        where trip_date between ? and ?
        {zone_sql}
        group by 1
        order by 1
        """,
        (start_date, end_date, *zone_params),
    )


def anomaly_markers(
    db_path: str,
    start_date: date,
    end_date: date,
    zones: tuple[int, ...],
) -> pd.DataFrame:
    if not table_exists(db_path, ANOMALIES_TABLE):
        return pd.DataFrame(columns=["trip_date", "total_revenue", "anomaly_count", "max_abs_z_score"])

    selected_zone_sql, selected_zone_params = zone_filter("pickup_zone_id", zones)
    anomaly_zone_sql, anomaly_zone_params = zone_filter("a.zone", zones)
    return run_duckdb_query(
        db_path,
        f"""
        with selected_daily as (
            select
                trip_date,
                round(sum(total_revenue_amount), 2) as total_revenue
            from {REVENUE_TABLE}
            where trip_date between ? and ?
            {selected_zone_sql}
            group by 1
        ),

        latest_anomaly_run as (
            select max(detected_at) as detected_at
            from {ANOMALIES_TABLE}
        ),

        matched_anomaly_dates as (
            select distinct
                cast(a.trip_date as date) as trip_date,
                a.zone,
                a.metric,
                a.z_score
            from {ANOMALIES_TABLE} as a
            join latest_anomaly_run as latest
                on a.detected_at = latest.detected_at
            where cast(a.trip_date as date) between ? and ?
              {anomaly_zone_sql}
        )

        select
            sd.trip_date,
            sd.total_revenue,
            count(*) as anomaly_count,
            round(max(abs(mad.z_score)), 2) as max_abs_z_score
        from selected_daily as sd
        join matched_anomaly_dates as mad
            on sd.trip_date = mad.trip_date
        group by 1, 2
        order by 1
        """,
        (start_date, end_date, *selected_zone_params, start_date, end_date, *anomaly_zone_params),
    )


def build_revenue_chart(timeseries: pd.DataFrame, markers: pd.DataFrame) -> go.Figure:
    figure = px.line(
        timeseries,
        x="trip_date",
        y="total_revenue",
        title="Daily Revenue with Anomaly Markers",
        labels={"trip_date": "Date", "total_revenue": "Total Revenue"},
    )
    figure.update_traces(line={"width": 2.5}, hovertemplate="%{x}<br>Revenue: $%{y:,.2f}<extra></extra>")
    figure.update_yaxes(tickprefix="$", separatethousands=True)
    figure.update_layout(legend_title_text="", margin={"l": 10, "r": 10, "t": 50, "b": 10})

    if not markers.empty:
        custom_data = markers[["anomaly_count", "max_abs_z_score"]].to_numpy()
        figure.add_trace(
            go.Scatter(
                x=markers["trip_date"],
                y=markers["total_revenue"],
                mode="markers",
                name="Anomaly",
                marker={"color": "#d62728", "size": 12, "symbol": "circle", "line": {"width": 1}},
                customdata=custom_data,
                hovertemplate=(
                    "%{x}<br>Revenue: $%{y:,.2f}<br>"
                    "Anomalies: %{customdata[0]}<br>Max |z|: %{customdata[1]:.2f}<extra></extra>"
                ),
            )
        )
    return figure


def build_zone_map(
    demand: pd.DataFrame,
    geojson: dict[str, Any],
    zone_lookup: pd.DataFrame,
) -> go.Figure:
    map_data = zone_lookup.merge(demand, on="zone_id", how="left")
    map_data["trip_count"] = map_data["trip_count"].fillna(0)
    map_data["total_revenue"] = map_data["total_revenue"].fillna(0)
    map_data["revenue_per_trip"] = map_data["revenue_per_trip"].fillna(0)

    figure = px.choropleth_map(
        map_data,
        geojson=geojson,
        locations="zone_id",
        featureidkey="properties.zone_id",
        color="trip_count",
        color_continuous_scale="YlOrRd",
        map_style="carto-positron",
        center={"lat": 40.7128, "lon": -74.0060},
        zoom=9,
        opacity=0.72,
        hover_name="zone_name",
        hover_data={
            "zone_id": True,
            "borough": True,
            "trip_count": ":,.0f",
            "total_revenue": ":$,.2f",
            "revenue_per_trip": ":$,.2f",
        },
        labels={"trip_count": "Trips"},
        title="Pickup Demand by TLC Zone",
    )
    figure.update_layout(margin={"l": 0, "r": 0, "t": 50, "b": 0}, height=620)
    return figure


def render_kpis(kpis: pd.DataFrame) -> None:
    metric_lookup = kpis.set_index("metric").to_dict(orient="index")
    total_trips = metric_lookup["total_trips"]
    total_revenue = metric_lookup["total_revenue"]
    avg_fare = metric_lookup["avg_fare"]
    avg_duration = metric_lookup["avg_duration"]

    col1, col2, col3, col4 = st.columns(4)
    col1.metric(
        "Total Trips",
        format_number(total_trips["current"]),
        format_delta(total_trips["change_pct"]),
    )
    col2.metric(
        "Total Revenue",
        format_money(total_revenue["current"]),
        format_delta(total_revenue["change_pct"]),
    )
    col3.metric(
        "Avg Fare",
        format_money(avg_fare["current"]),
        format_delta(avg_fare["change_pct"]),
    )
    col4.metric(
        "Avg Duration",
        format_decimal(avg_duration["current"], " min"),
        format_delta(avg_duration["change_pct"]),
    )


def main() -> None:
    st.title("NYC Taxi Lakehouse Dashboard")

    with st.sidebar:
        st.header("Filters")
        db_path = st.text_input("DuckDB warehouse", value=str(DEFAULT_DUCKDB_PATH))
        shapefile_path = st.text_input("TLC zone shapefile", value=str(DEFAULT_ZONE_SHAPEFILE))

    warehouse_path = Path(db_path)
    if not warehouse_path.exists():
        st.error(f"DuckDB warehouse not found: {warehouse_path}")
        st.stop()

    db_path_str = str(warehouse_path.resolve())
    if not table_exists(db_path_str, REVENUE_TABLE):
        st.error(f"Required table `{REVENUE_TABLE}` was not found. Run the dbt gold models first.")
        st.stop()

    geojson, zone_lookup, shapefile_error = load_zone_shapes(shapefile_path)
    zone_label_lookup = {}
    if not zone_lookup.empty:
        zone_label_lookup = {
            int(row.zone_id_int): f"{int(row.zone_id_int)} - {row.zone_name}"
            for row in zone_lookup.itertuples(index=False)
        }

    min_date, max_date = date_bounds(db_path_str)
    default_start = max(min_date, max_date - timedelta(days=90))
    zones = zone_options(db_path_str)

    with st.sidebar:
        selected_range = st.date_input(
            "Date range",
            value=(default_start, max_date),
            min_value=min_date,
            max_value=max_date,
        )
        selected_zones = st.multiselect(
            "Pickup zones",
            options=zones,
            default=[],
            format_func=lambda zone: zone_label_lookup.get(int(zone), f"Zone {zone}"),
            help="Leave blank to include all zones.",
        )

    if isinstance(selected_range, tuple) and len(selected_range) == 2:
        start_date, end_date = selected_range
    else:
        start_date = end_date = selected_range

    if start_date > end_date:
        st.error("Start date must be before or equal to end date.")
        st.stop()

    selected_zone_tuple = tuple(int(zone) for zone in selected_zones)
    st.caption(
        f"Showing {start_date:%Y-%m-%d} to {end_date:%Y-%m-%d}"
        + (" for selected zones." if selected_zone_tuple else " for all pickup zones.")
    )

    render_kpis(kpi_values(db_path_str, start_date, end_date, selected_zone_tuple))

    timeseries = revenue_timeseries(db_path_str, start_date, end_date, selected_zone_tuple)
    markers = anomaly_markers(db_path_str, start_date, end_date, selected_zone_tuple)
    st.plotly_chart(build_revenue_chart(timeseries, markers), width="stretch")

    demand = demand_by_zone(db_path_str, start_date, end_date, selected_zone_tuple)
    if shapefile_error:
        st.warning(shapefile_error)
        st.dataframe(demand.head(25), width="stretch")
    else:
        demand["zone_id"] = demand["zone_id"].astype(str)
        st.plotly_chart(build_zone_map(demand, geojson, zone_lookup), width="stretch")


if __name__ == "__main__":
    main()
