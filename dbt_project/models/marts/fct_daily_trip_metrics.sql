select
    cast(pickup_at as date) as service_date,
    count(*) as trip_count,
    sum(passenger_count) as passenger_count,
    sum(trip_distance) as trip_distance,
    sum(fare_amount) as fare_amount,
    sum(total_amount) as total_amount
from {{ ref('stg_trips') }}
group by 1
