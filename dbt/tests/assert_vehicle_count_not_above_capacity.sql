{{ config(severity='warn') }}

select
    fact.snapshot_key,
    fact.station_id,
    fact.observed_at,
    fact.num_vehicles_available,
    station.capacity
from {{ ref('fact_station_status') }} as fact
left join {{ ref('dim_station') }} as station
    on fact.station_key = station.station_key
where station.capacity is not null
  and fact.num_vehicles_available > station.capacity