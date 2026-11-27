{% snapshot dim_station_snapshot %}

{{
    config(
      target_schema='core_snapshot',
      unique_key='station_natural_key',
      strategy='check',
      check_cols=['station_name', 'latitude', 'longitude', 'capacity']
    )
}}

with latest_stations as (
    select
        provider_id || '|' || station_id as station_natural_key,
        provider_id,
        station_id,
        station_name,
        latitude,
        longitude,
        capacity,
        source_last_updated,
        row_number() over (
            partition by provider_id, station_id
            order by source_last_updated desc
        ) as rn
    from {{ source(var('landing_source'), 'src_station_information') }}
)

select
    station_natural_key,
    provider_id,
    station_id,
    station_name,
    latitude,
    longitude,
    capacity,
    source_last_updated
from latest_stations
where rn = 1

{% endsnapshot %}
