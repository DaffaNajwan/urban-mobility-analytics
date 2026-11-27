select
    snapshot_key,
    provider_id,
    station_id,
    observed_at,
    num_vehicles_available,
    num_docks_available,
    is_installed,
    is_renting,
    is_returning,
    source_last_updated,
    ingested_at,
    object_key,
    ingestion_id
from {{ source(var('landing_source'), 'src_station_status') }}