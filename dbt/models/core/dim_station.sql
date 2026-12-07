with station_snapshot as (
    select * from {{ ref('dim_station_snapshot') }}
),

versioned as (
    -- Effective dating uses the source time (source_last_updated), not the dbt
    -- execution time: fact.observed_at comes from the feed, so the join must
    -- use the same time axis to keep station_key from being NULL.
    select
        snapshot.*,
        row_number() over (
            partition by station_natural_key
            order by source_last_updated, dbt_scd_id
        ) as version_rank,
        lead(source_last_updated) over (
            partition by station_natural_key
            order by source_last_updated, dbt_scd_id
        ) as next_source_last_updated
    from station_snapshot as snapshot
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
    case
        when version_rank = 1 then '-infinity'::timestamptz
        else source_last_updated
    end as valid_from,
    coalesce(next_source_last_updated, '9999-12-31 00:00:00+00'::timestamptz) as valid_to,
    (next_source_last_updated is null) as is_current
from versioned