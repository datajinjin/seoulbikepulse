select
    station_id,
    station_name,
    batch_dt,
    batch_hour,
    polled_at,
    station_latitude,
    station_longitude,
    rack_total_cnt,
    parking_bike_cnt,
    round(parking_bike_cnt::numeric / nullif(rack_total_cnt, 0) * 100, 1) as utilization_pct,
    (rack_total_cnt - parking_bike_cnt) as empty_docks
from {{ ref('stg_snapshots') }}
where is_valid = true
