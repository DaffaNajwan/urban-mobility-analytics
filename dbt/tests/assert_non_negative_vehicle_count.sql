select snapshot_key, num_vehicles_available
from {{ ref('fact_station_status') }}
where num_vehicles_available < 0