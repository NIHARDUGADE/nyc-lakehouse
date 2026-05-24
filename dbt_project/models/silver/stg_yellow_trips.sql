{{
  config(
    materialized='incremental',
    unique_key='yellow_trip_surrogate_key',
    incremental_strategy='delete+insert',
    on_schema_change='sync_all_columns'
  )
}}

with bronze as (
    select *
    from delta_scan('../data/lake/bronze/yellow_trips/')
    {% if is_incremental() %}
    where try_cast(_ingested_at as timestamp) >= (
        select coalesce(max(_ingested_at), timestamp '1900-01-01')
        from {{ this }}
    )
    {% endif %}
),

typed as (
    select
        try_cast(tpep_pickup_datetime as timestamp) as tpep_pickup_datetime,
        try_cast(tpep_dropoff_datetime as timestamp) as tpep_dropoff_datetime,
        case
            when try_cast(passenger_count as integer) between 1 and 6
                then try_cast(passenger_count as integer)
            else 1
        end as passenger_count,
        try_cast(trip_distance as double) as trip_distance,
        try_cast(fare_amount as double) as fare_amount,
        coalesce(try_cast(tip_amount as double), 0.0) as tip_amount,
        try_cast(PULocationID as integer) as PULocationID,
        try_cast(DOLocationID as integer) as DOLocationID,
        try_cast(_source_row_number as bigint) as _source_row_number,
        try_cast(_ingested_at as timestamp) as _ingested_at,
        try_cast(_source_file as varchar) as _source_file,
        try_cast(_batch_id as varchar) as _batch_id
    from bronze
),

validated as (
    select
        *,
        date_diff('minute', tpep_pickup_datetime, tpep_dropoff_datetime)
            as trip_duration_minutes,
        cast(tpep_pickup_datetime as date) as trip_date
    from typed
    where tpep_pickup_datetime is not null
      and tpep_dropoff_datetime is not null
      and cast(tpep_pickup_datetime as date) >= date '2022-01-01'
      and cast(tpep_pickup_datetime as date) < date '2024-01-01'
      and trip_distance between 0 and 100
      and fare_amount between 0 and 500
      and tip_amount between 0 and 500
),

quality_filtered as (
    select *
    from validated
    where trip_duration_minutes between 1 and 300
),

hashed as (
    select
        *,
        md5(
            concat_ws(
                '|',
                coalesce(cast(tpep_pickup_datetime as varchar), ''),
                coalesce(cast(tpep_dropoff_datetime as varchar), ''),
                coalesce(cast(passenger_count as varchar), ''),
                coalesce(cast(trip_distance as varchar), ''),
                coalesce(cast(fare_amount as varchar), ''),
                coalesce(cast(tip_amount as varchar), ''),
                coalesce(cast(PULocationID as varchar), ''),
                coalesce(cast(DOLocationID as varchar), '')
            )
        ) as row_hash
    from quality_filtered
),

surrogate_keyed as (
    select
        *,
        md5(
            concat_ws(
                '|',
                coalesce(_source_file, ''),
                coalesce(cast(_source_row_number as varchar), ''),
                row_hash
            )
        )
            as yellow_trip_surrogate_key
    from hashed
)

select
    yellow_trip_surrogate_key,
    row_hash,
    tpep_pickup_datetime,
    tpep_dropoff_datetime,
    passenger_count,
    trip_distance,
    fare_amount,
    tip_amount,
    PULocationID,
    DOLocationID,
    trip_duration_minutes,
    trip_date,
    _source_row_number,
    _ingested_at,
    _source_file,
    _batch_id
from surrogate_keyed
