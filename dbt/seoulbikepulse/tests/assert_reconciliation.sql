with staging_count as (select count(*) as cnt from {{ ref('stg_snapshots') }}),
core_count as (select count(*) as cnt from {{ ref('core_snapshots') }}),
quarantine_count as (select count(*) as cnt from {{ ref('quarantine_snapshots') }})

select
    (select cnt from staging_count) as staging_cnt,
    (select cnt from core_count) + (select cnt from quarantine_count) as core_plus_quarantine_cnt
where (select cnt from staging_count) != (select cnt from core_count) + (select cnt from quarantine_count)
