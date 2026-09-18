with bounds as (
    select min(batch_dt) as min_dt, max(batch_dt) as max_dt from {{ ref('core_snapshots') }}
),
date_spine as (
    select generate_series((select min_dt from bounds), (select max_dt from bounds), interval '1 day')::date as date_day
)
select
    date_day,
    extract(dow from date_day)::int as day_of_week,
    (extract(dow from date_day) in (0, 6)) as is_weekend
from date_spine
