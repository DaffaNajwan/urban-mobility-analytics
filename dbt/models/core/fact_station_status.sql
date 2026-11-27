{{
    config(
        materialized='incremental',
        unique_key='snapshot_key',
        on_schema_change='fail',
        post_hook=[
            "create index if not exists idx_fact_station_status_observed on {{ this }} (observed_at)",
            "create index if not exists idx_fact_station_status_station on {{ this }} (station_key)"
        ]
    )
}}

with status as (
    select * from {{ ref('stg_station_status') }}
    {% if is_incremental() %}
    where observed_at >= (
        select coalesce(max(observed_at), timestamp '1900-01-01')
        from {{ this }}
    ) - interval '{{ var("fact_lookback_hours", 1) }} hour'
    {% endif %}
),

station as (
    select * from {{ ref('dim_station') }}
),

joined as (
    select
        status.snapshot_key,
        station.station_key,
        status.provider_id,
        status.station_id,
        status.observed_at,
        status.num_vehicles_available,
        status.num_docks_available,
        status.is_installed,
        status.is_renting,
        status.is_returning,
        status.source_last_updated,
        status.ingested_at,
        status.object_key,
        status.ingestion_id
    from status
    left join station
        on status.provider_id = station.provider_id
       and status.station_id = station.station_id
       and status.observed_at >= station.valid_from
       and status.observed_at < station.valid_to
)

select * from joined
