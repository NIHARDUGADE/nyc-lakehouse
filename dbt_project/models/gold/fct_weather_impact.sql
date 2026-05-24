{{
  config(
    materialized='table'
  )
}}

with daily_demand as (
    select
        trip_date,
        count(*) as trip_count,
        count(distinct PULocationID) as active_pickup_zones,
        avg(fare_amount) as average_fare_amount
    from {{ ref('stg_yellow_trips') }}
    group by 1
),

weather as (
    select
        cast(weather_date as date) as trip_date,
        avg(cast(temperature_f as double)) as average_temperature_f,
        sum(cast(rain_inches as double)) as total_rain_inches
    from {{ ref('stg_weather') }}
    group by 1
),

joined as (
    select
        demand.trip_date,
        demand.trip_count,
        demand.active_pickup_zones,
        demand.average_fare_amount,
        weather.average_temperature_f,
        weather.total_rain_inches
    from daily_demand as demand
    inner join weather
        on demand.trip_date = weather.trip_date
),

correlated as (
    select
        *,
        corr(average_temperature_f, trip_count) over ()
            as temperature_trip_demand_correlation,
        corr(total_rain_inches, trip_count) over ()
            as rain_trip_demand_correlation
    from joined
)

select
    {{ generate_surrogate_key(['trip_date']) }} as weather_impact_key,
    trip_date,
    trip_count,
    active_pickup_zones,
    average_fare_amount,
    average_temperature_f,
    total_rain_inches,
    temperature_trip_demand_correlation,
    rain_trip_demand_correlation,
    {{ audit_columns() }}
from correlated
