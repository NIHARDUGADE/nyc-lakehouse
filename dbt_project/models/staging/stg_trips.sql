with source as (
    select * from {{ source('raw', 'trips') }}
),

renamed as (
    select
        cast(pickup_datetime as timestamp) as pickup_at,
        cast(dropoff_datetime as timestamp) as dropoff_at,
        cast(passenger_count as integer) as passenger_count,
        cast(trip_distance as double) as trip_distance,
        cast(fare_amount as double) as fare_amount,
        cast(total_amount as double) as total_amount
    from source
)

select *
from renamed
where pickup_at is not null
  and dropoff_at is not null
