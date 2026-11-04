with station_snapshot as (
    select * from {{ ref('dim_station_snapshot') }}
)

select
    dbt_scd_id as station_key,
    station_natural_key,
    provider_id,
    station_id,
    station_name,
    latitude,
    longitude,
    capacity,
    dbt_valid_from as valid_from,
    coalesce(dbt_valid_to, '9999-12-31'::timestamp) as valid_to,
    (dbt_valid_to is null) as is_current
from station_snapshot