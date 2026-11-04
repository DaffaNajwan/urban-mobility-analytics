with fact as (
    select * from {{ ref('fact_station_status') }}
),

station as (
    select * from {{ ref('dim_station') }}
)

select
    fact.*,
    station.station_name,
    station.capacity,
    case
        when station.capacity is null or station.capacity = 0 then null
        else fact.num_vehicles_available::numeric / station.capacity
    end as availability_ratio,
    (fact.num_vehicles_available = 0) as is_empty,
    (fact.num_docks_available = 0) as is_full,
    (fact.is_renting and fact.is_returning) as is_service_available
from fact
left join station
    on fact.station_key = station.station_key