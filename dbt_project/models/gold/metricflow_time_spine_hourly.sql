{{
  config(
    materialized='table'
  )
}}

select
    cast(date_hour as timestamp) as date_hour
from generate_series(
    timestamp '2020-01-01 00:00:00',
    timestamp '2030-12-31 23:00:00',
    interval 1 hour
) as spine(date_hour)
