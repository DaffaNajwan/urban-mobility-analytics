with date_spine as (
    select generate_series(
        date '2020-01-01',
        date '2030-12-31',
        interval '1 day'
    )::date as date_day
)

select
    date_day,
    extract(year from date_day)::int as year,
    extract(month from date_day)::int as month,
    extract(day from date_day)::int as day,
    extract(dow from date_day)::int as day_of_week,
    (extract(dow from date_day) in (0, 6)) as is_weekend
from date_spine