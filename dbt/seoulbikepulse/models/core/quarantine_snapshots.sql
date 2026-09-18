{{ config(schema='quarantine', alias='quarantine_snapshots') }}

select
    station_id,
    station_name,
    batch_dt,
    batch_hour,
    rack_total_cnt,
    parking_bike_cnt,
    station_latitude,
    station_longitude,
    case
        when station_id is null then 'missing_station_id'
        when rack_total_cnt is null or rack_total_cnt <= 0 then 'missing_or_zero_rack_total'
        when parking_bike_cnt is null then 'missing_parking_count'
        when parking_bike_cnt < 0 then 'negative_parking_count'
        when parking_bike_cnt > rack_total_cnt then 'utilization_overflow'
        when station_latitude is null or station_latitude = 0 then 'missing_coordinates'
        when station_longitude is null or station_longitude = 0 then 'missing_coordinates'
        else 'unknown'
    end as failure_reason
from {{ ref('stg_snapshots') }}
where is_valid = false
