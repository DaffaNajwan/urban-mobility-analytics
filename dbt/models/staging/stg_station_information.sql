select
    provider_id,
    station_id,
    station_name,
    latitude,
    longitude,
    capacity,
    source_last_updated,
    ingested_at,
    object_key,
    ingestion_id
from {{ source(var('landing_source'), 'src_station_information') }}