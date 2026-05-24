{{
  config(
    materialized='table'
  )
}}

with trips as (
    select
        trip_date,
        PULocationID as pickup_zone_id,
        fare_amount,
        coalesce(tip_amount, 0.0) as tip_amount
    from {{ ref('stg_yellow_trips') }}
),

daily_revenue as (
    select
        trip_date,
        pickup_zone_id,
        count(*) as trip_count,
        sum(fare_amount) as total_fare_amount,
        sum(fare_amount + tip_amount) as total_revenue_amount,
        avg(fare_amount) as average_fare_amount,
        sum(tip_amount) as total_tip_amount,
        case
            when sum(fare_amount) > 0
                then round(100.0 * sum(tip_amount) / sum(fare_amount), 2)
            else 0.0
        end as tip_percentage
    from trips
    group by 1, 2
)

select
    {{ generate_surrogate_key(['trip_date', 'pickup_zone_id']) }} as daily_revenue_key,
    trip_date,
    pickup_zone_id,
    trip_count,
    total_fare_amount,
    total_revenue_amount,
    average_fare_amount,
    total_tip_amount,
    tip_percentage,
    {{ audit_columns() }}
from daily_revenue
