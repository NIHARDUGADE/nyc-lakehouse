---
title: NYC Taxi Lakehouse Analysis
---

# NYC Taxi Lakehouse Analysis

This report reads from the DuckDB warehouse source `warehouse`, which should point to
`data/lake/warehouse.duckdb`. The SQL blocks below expect the dbt gold model
`gold.fct_daily_revenue` and the observability table `main.anomalies`.

```sql executive_summary
select
    min(trip_date) as first_trip_date,
    max(trip_date) as last_trip_date,
    count(distinct pickup_zone_id) as active_zones,
    sum(trip_count) as total_trips,
    round(sum(total_revenue_amount), 2) as total_revenue,
    round(avg(average_fare_amount), 2) as average_fare,
    round(sum(total_revenue_amount) / nullif(sum(trip_count), 0), 2) as revenue_per_trip
from warehouse.gold.fct_daily_revenue
```

```sql latest_revenue
select
    trip_date,
    round(sum(total_revenue_amount), 2) as total_revenue,
    sum(trip_count) as trip_count
from warehouse.gold.fct_daily_revenue
group by 1
order by trip_date desc
limit 1
```

```sql recent_anomaly_count
with latest_run as (
    select max(detected_at) as detected_at
    from warehouse.main.anomalies
)
select
    count(*) as anomaly_count
from warehouse.main.anomalies
join latest_run using (detected_at)
```

## Executive Summary

The gold layer currently covers <Value data={executive_summary} column=first_trip_date />
through <Value data={executive_summary} column=last_trip_date />, with
<Value data={executive_summary} column=total_trips /> validated trips across
<Value data={executive_summary} column=active_zones /> pickup zones.

Total fare-plus-tip revenue is <Value data={executive_summary} column=total_revenue />,
with an average fare of <Value data={executive_summary} column=average_fare /> and
revenue per trip of <Value data={executive_summary} column=revenue_per_trip />.
The most recent daily revenue observation is <Value data={latest_revenue} column=total_revenue />
from <Value data={latest_revenue} column=trip_date />. The anomaly detector has flagged
<Value data={recent_anomaly_count} column=anomaly_count /> observations in its latest run.

```sql daily_revenue
select
    trip_date,
    round(sum(total_revenue_amount), 2) as total_revenue,
    sum(trip_count) as trip_count
from warehouse.gold.fct_daily_revenue
group by 1
order by 1
```

## Daily Revenue Trend

Daily revenue is aggregated across all pickup zones from the gold fact table. Sharp changes
should be interpreted alongside demand because revenue can move through trip volume, average
fare, or both.

<LineChart
    data={daily_revenue}
    x=trip_date
    y=total_revenue
    title="Daily Revenue Over Time"
/>

```sql top_10_zones_by_demand
select
    cast(pickup_zone_id as varchar) as zone,
    sum(trip_count) as trips,
    round(sum(total_revenue_amount), 2) as total_revenue,
    round(avg(average_fare_amount), 2) as average_fare
from warehouse.gold.fct_daily_revenue
group by 1
order by trips desc
limit 10
```

## Top Demand Zones

The zones below concentrate the highest trip demand. These locations should be monitored first
when investigating system-wide revenue movement because they carry the largest volume weight.

<BarChart
    data={top_10_zones_by_demand}
    x=zone
    y=trips
    title="Top 10 Pickup Zones by Demand"
/>

```sql latest_anomalies
with latest_run as (
    select max(detected_at) as detected_at
    from warehouse.main.anomalies
)
select
    detected_at,
    trip_date,
    zone,
    metric,
    round(value, 2) as value,
    round(z_score, 2) as z_score,
    case
        when z_score > 0 then 'High revenue'
        else 'Low revenue'
    end as anomaly_direction
from warehouse.main.anomalies
join latest_run using (detected_at)
order by abs(z_score) desc
```

## Anomalies Detected in the Latest Run

<DataTable
    data={latest_anomalies}
    title="Recent Revenue Anomalies"
/>

```sql anomaly_drivers
with latest_run as (
    select max(detected_at) as detected_at
    from warehouse.main.anomalies
),

latest_anomalies as (
    select
        detected_at,
        trip_date,
        zone,
        metric,
        value,
        z_score
    from warehouse.main.anomalies
    join latest_run using (detected_at)
),

matched_revenue_days as (
    select
        a.detected_at,
        a.trip_date,
        a.zone,
        a.metric,
        a.value,
        a.z_score,
        d.trip_count,
        d.total_revenue_amount,
        d.average_fare_amount
    from latest_anomalies as a
    left join warehouse.gold.fct_daily_revenue as d
        on d.pickup_zone_id = a.zone
       and d.trip_date = a.trip_date
),

baseline as (
    select
        m.*,
        avg(d.trip_count) as baseline_trip_count,
        stddev_samp(d.trip_count) as baseline_trip_count_stddev,
        avg(d.average_fare_amount) as baseline_average_fare,
        stddev_samp(d.average_fare_amount) as baseline_average_fare_stddev
    from matched_revenue_days as m
    left join warehouse.gold.fct_daily_revenue as d
        on d.pickup_zone_id = m.zone
       and d.trip_date >= m.trip_date - interval 30 day
       and d.trip_date < m.trip_date
    group by
        m.detected_at,
        m.zone,
        m.metric,
        m.value,
        m.z_score,
        m.trip_date,
        m.trip_count,
        m.total_revenue_amount,
        m.average_fare_amount
)

select
    detected_at,
    trip_date,
    zone,
    metric,
    round(value, 2) as anomaly_value,
    round(z_score, 2) as z_score,
    trip_count,
    round(baseline_trip_count, 1) as baseline_trip_count,
    round(average_fare_amount, 2) as average_fare,
    round(baseline_average_fare, 2) as baseline_average_fare,
    case
        when trip_date is null
            then 'The matching revenue day could not be recovered.'
        when z_score > 0
             and trip_count > baseline_trip_count + 2 * coalesce(baseline_trip_count_stddev, 0)
            then 'Higher trip demand was the primary driver of the revenue spike.'
        when z_score > 0
             and average_fare_amount > baseline_average_fare + 2 * coalesce(baseline_average_fare_stddev, 0)
            then 'Higher average fare was the primary driver of the revenue spike.'
        when z_score < 0
             and trip_count < baseline_trip_count - 2 * coalesce(baseline_trip_count_stddev, 0)
            then 'Lower trip demand was the primary driver of the revenue drop.'
        when z_score < 0
             and average_fare_amount < baseline_average_fare - 2 * coalesce(baseline_average_fare_stddev, 0)
            then 'Lower average fare was the primary driver of the revenue drop.'
        else 'Revenue moved outside the zone baseline without one dominant trip-count or fare driver.'
    end as likely_driver
from baseline
order by abs(z_score) desc, detected_at desc
```

## What Drove the Anomalies

The detector flags a zone when daily `total_revenue` is more than 5 standard deviations from
that zone's recent baseline, after minimum baseline and trip-count filters. In practice, a high anomaly is usually caused by a demand surge,
a higher average fare mix, or both; a low anomaly is usually caused by lower demand or a lower
average fare mix.

The table below joins the latest anomaly run back to the gold revenue fact table, then compares
the matched day to the prior 30 days for the same zone.

<DataTable
    data={anomaly_drivers}
    title="Anomaly Driver Explanation"
/>
