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
        select coalesce(max(date_day + (hour * interval '1 hour')), timestamp '1900-01-01')::timestamptz
        from {{ this }}
    ) - interval '{{ var("mart_hourly_lookback_hours", 3) }} hour'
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
    md5(aggregated.station_key || '|' || aggregated.date_day::text || '|' || aggregated.hour::text) as station_hour_key,
    aggregated.date_day,
    aggregated.hour,
    aggregated.station_key,
    aggregated.provider_id,
    aggregated.station_id,
    aggregated.station_name,
    aggregated.snapshot_count,
    aggregated.avg_vehicles_available,
    aggregated.min_vehicles_available,
    aggregated.max_vehicles_available,
    aggregated.avg_docks_available,
    aggregated.empty_events,
    aggregated.full_events,
    aggregated.availability_rate,
    aggregated.empty_rate,
    aggregated.full_rate,
    aggregated.service_availability_rate,
    dim_date.day_of_week,
    dim_date.is_weekend
from aggregated
left join {{ ref('dim_date') }} as dim_date
    on aggregated.date_day = dim_date.date_day
