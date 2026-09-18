-- Staging: raw.station_snapshots -> 타입 캐스팅 + 페이지네이션 중복 제거 + 유효성 플래그
-- API가 모든 값을 문자열로 내려주므로(docs/api_spec.md 참고) 안전한 캐스팅이 핵심이다.

with source as (
    select * from raw.station_snapshots
),

-- 페이지네이션 경계에서 동일 station_id가 같은 시간대에 중복 적재되는 경우 제거
dedup as (
    select
        *,
        row_number() over (
            partition by station_id, batch_dt, batch_hour
            order by loaded_at asc
        ) as rn
    from source
),

casted as (
    select
        station_id,
        station_name,
        batch_dt,
        batch_hour,
        polled_at,
        -- 빈 문자열('')은 NULLIF로 NULL 처리 후 캐스팅해야 오류 없이 안전하게 변환된다
        nullif(station_latitude, '')::numeric  as station_latitude,
        nullif(station_longitude, '')::numeric as station_longitude,
        nullif(rack_total_cnt, '')::int        as rack_total_cnt,
        nullif(parking_bike_cnt, '')::int      as parking_bike_cnt,
        nullif(shared_ratio, '')::numeric      as shared_ratio
    from dedup
    where rn = 1
)

select
    *,
    case
        when station_id is null then false
        when rack_total_cnt is null or rack_total_cnt <= 0 then false
        when parking_bike_cnt is null then false
        when parking_bike_cnt < 0 then false                              -- 음수 값 (상류 버그)
        when parking_bike_cnt > rack_total_cnt then false                 -- 거치율 오류 (재고 초과)
        when station_latitude is null or station_latitude = 0 then false  -- 좌표 누락
        when station_longitude is null or station_longitude = 0 then false
        else true
    end as is_valid
from casted
