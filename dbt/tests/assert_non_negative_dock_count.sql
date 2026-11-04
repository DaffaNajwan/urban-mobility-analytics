select snapshot_key, num_docks_available
from {{ ref('fact_station_status') }}
where num_docks_available < 0