-- fact_station_hourly: grain = 대여소 1개 x 날짜 1일 x 시간 1시간
--
-- dim_station(마스터 메타데이터, SCD2)과 core_snapshots(실시간 재고 관측값)를 조인한다.
-- 폐쇄된 대여소(is_closed=true)의 스냅샷은 분석에서 제외하는 것이 원칙이지만,
-- '실시간 API가 폐쇄 이후에도 한동안 유령 데이터를 반환하는 문제'(docs/api_spec.md 5번)를
-- 그대로 보여주기 위해 여기서는 걸러내지 않고 플래그만 남긴다 -- 이 자체가 실무에서
-- "왜 마스터 데이터와 실시간 데이터를 함께 봐야 하는가"를 보여주는 좋은 사례다.

with snapshots as (
    select * from {{ ref('core_snapshots') }}
),

stations as (
    select * from {{ ref('dim_station') }}
)

select
    s.station_id,
    s.batch_dt as snapshot_date,
    s.batch_hour as snapshot_hour,
    d.station_key,
    d.district,
    d.capacity as master_capacity,
    d.is_closed,
    s.rack_total_cnt as observed_rack_total,   -- 실시간 API가 보고하는 정원 (마스터와 다를 수 있음 -> 데이터 정합성 체크 포인트)
    s.parking_bike_cnt,
    s.empty_docks,
    s.utilization_pct,
    (s.parking_bike_cnt = 0) as is_out_of_bikes,
    (s.empty_docks = 0)      as is_full,
    (d.station_key is null)  as master_lookup_failed,  -- 마스터에 없는 station_id가 실시간 API에만 존재하는 경우 (품질 이슈 신호)
    s.station_latitude,
    s.station_longitude
from snapshots s
left join stations d
    on s.station_id = d.station_id
    and s.batch_dt >= d.valid_from
    and (d.valid_to is null or s.batch_dt <= d.valid_to)
