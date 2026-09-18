-- dim_station: Slowly Changing Dimension Type 2
--
-- 이 SCD2는 실시간 재고 수치가 아니라, 대여소의 '정적 메타데이터'
-- (raw.station_master -- 실시간 재고 API와는 별개의 소스)를 기준으로 한다.
-- 재고는 매 순간 바뀌는 관측값(fact)이지 차원 속성이 아니므로 SCD2 대상이 아니다.
--
-- capacity/district/closed_at처럼 '가끔 바뀌지만 바뀌면 과거 해석에 영향을 주는' 속성만
-- historical tracking이 필요하다. 예: ST-5가 2026-09-03 정원 증설되었는데 이를 소급 적용하면
-- 그 이전 날짜의 거치율(utilization) 계산이 실제보다 낮게 왜곡된다.
-- 마찬가지로 ST-120처럼 폐쇄된 대여소는 폐쇄 시점 이후의 재고 스냅샷을 분석에서 제외해야 한다.

with master as (
    select * from {{ ref('stg_station_master') }}
),

with_valid_to as (
    select
        station_id,
        district,
        capacity,
        opened_at,
        closed_at,
        effective_date as valid_from,
        lead(effective_date) over (partition by station_id order by effective_date) - interval '1 day' as valid_to_raw
    from master
)

select
    md5(station_id || '-' || valid_from::text) as station_key,
    station_id,
    district,
    capacity,
    opened_at,
    closed_at,
    (closed_at is not null) as is_closed,
    valid_from,
    valid_to_raw::date as valid_to,
    (valid_to_raw is null) as is_current
from with_valid_to
