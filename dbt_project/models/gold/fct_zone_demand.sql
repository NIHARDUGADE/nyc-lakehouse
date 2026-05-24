{{
  config(
    materialized='table'
  )
}}

with hourly_demand as (
    select
        date_trunc('hour', tpep_pickup_datetime) as pickup_hour,
        PULocationID as pickup_zone_id,
        count(*) as trip_count
    from {{ ref('stg_yellow_trips') }}
    group by 1, 2
),

windowed as (
    select
        pickup_hour,
        cast(pickup_hour as date) as trip_date,
        pickup_zone_id,
        trip_count,
        avg(trip_count) over (
            partition by pickup_zone_id
            order by pickup_hour
            range between interval 7 day preceding and current row
        ) as rolling_7d_avg_trip_count
    from hourly_demand
)

select
    {{ generate_surrogate_key(['pickup_hour', 'pickup_zone_id']) }} as zone_demand_key,
    pickup_hour,
    trip_date,
    pickup_zone_id,
    trip_count,
    rolling_7d_avg_trip_count,
    {{ audit_columns() }}
from windowed
