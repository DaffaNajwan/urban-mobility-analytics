{{
    config(
        materialized='incremental',
        unique_key='station_hour_key',
        on_schema_change='fail',
        post_hook=[
            "create index if not exists idx_mart_station_hourly_lookup on {{ this }} (date_day, station_key)"
        ]
    )
}}

with station_status as (
    select * from {{ ref('int_station_status_metrics') }}
    {% if is_incremental() %}
    where observed_at >= (
        select coalesce(max(date_day + (hour * interval '1 hour')), timestamp '1900-01-01')
        from {{ this }}
    ) - interval '3 hour'
    {% endif %}
),

aggregated as (
    select
        date(observed_at) as date_day,
        extract(hour from observed_at)::int as hour,
        station_key,
        max(provider_id) as provider_id,
        max(station_id) as station_id,
        max(station_name) as station_name,
        count(*) as snapshot_count,
        avg(num_vehicles_available) as avg_vehicles_available,
        min(num_vehicles_available) as min_vehicles_available,
        max(num_vehicles_available) as max_vehicles_available,
        avg(num_docks_available) as avg_docks_available,
        sum(case when is_empty then 1 else 0 end) as empty_events,
        sum(case when is_full then 1 else 0 end) as full_events,
        avg(availability_ratio) as availability_rate,
        sum(case when is_empty then 1 else 0 end)::numeric / nullif(count(*), 0) as empty_rate,
        sum(case when is_full then 1 else 0 end)::numeric / nullif(count(*), 0) as full_rate,
        sum(case when is_service_available then 1 else 0 end)::numeric / nullif(count(*), 0) as service_availability_rate
    from station_status
    group by 1, 2, 3
)

select
    md5(station_key || '|' || date_day::text || '|' || hour::text) as station_hour_key,
    date_day,
    hour,
    station_key,
    provider_id,
    station_id,
    station_name,
    snapshot_count,
    avg_vehicles_available,
    min_vehicles_available,
    max_vehicles_available,
    avg_docks_available,
    empty_events,
    full_events,
    availability_rate,
    empty_rate,
    full_rate,
    service_availability_rate,
    extract(dow from date_day)::int as day_of_week,
    (extract(dow from date_day) in (0, 6)) as is_weekend
from aggregated
