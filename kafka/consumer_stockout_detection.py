"""
Kafka Consumer — 실시간 재고 고갈(자전거 0대 지속) 탐지.

배치 파이프라인(dim_station/fact_station_hourly)은 시간 단위 집계라 정확하지만
"지금 당장 자전거가 없다"는 것을 아는 데는 최대 1시간까지 지연될 수 있다.
반면 이 컨슈머는 폴링 주기(수십 초~1분)마다 즉시 감지한다.

탐지 규칙:
    같은 대여소가 연속 N회(기본 3회) 관측에서 parkingBikeTotCnt == 0 이면
    '재고 고갈'로 판단해 알림을 적재한다.

주의(수정 이력, 2차): 이전 버전은 state update(upsert_state)와 alert insert가
각각 별도 트랜잭션(각자 conn.commit())으로 분리되어 있었다. state가 커밋된
직후, alert가 insert되기 전에 consumer가 죽으면:
    - 재시작 후 Kafka는 offset이 커밋 안 됐으니 같은 메시지를 재전달한다
    - 그런데 DB에는 이미 count=3이 있어 count가 4로 넘어간다
    - `count == threshold`(정확히 일치)였기 때문에 4는 3과 다르므로
      조건을 다시는 만족시키지 못해 이 alert는 영원히 유실된다
지금은 (1) state update와 alert insert를 하나의 트랜잭션으로 묶어 원자적으로
처리하고, (2) `count == threshold`를 `count >= threshold`로 바꿔 혹시 카운트가
threshold를 건너뛰어도 다음 관측에서 다시 조건을 만족하도록 했다. 다만 이것도
"메시지 자체를 완전히 놓치는" 극단적 케이스까지 막지는 못한다 — 완전한
exactly-once를 위해서는 (station_id, polled_at) 단위의 처리 이력 테이블이
추가로 필요하며, 이는 README의 Future Improvements에 명시했다.
"""
from __future__ import annotations

import argparse
import json

import psycopg

from kafka import KafkaConsumer


def get_state(conn, station_id: str) -> tuple[int, str | None]:
    """이 대여소의 현재 연속 0 카운트와, 그 연속 구간이 시작된 시각(ISO 문자열)을 가져온다."""
    with conn.cursor() as cur:
        cur.execute(
            "SELECT consecutive_zero_count, streak_started_at FROM ops.stockout_state WHERE station_id = %s",
            (station_id,),
        )
        row = cur.fetchone()
    if row is None:
        return 0, None
    return row[0], row[1]


def _upsert_state_no_commit(conn, station_id: str, count: int, streak_started_at: str | None) -> None:
    """커밋하지 않는 내부 버전. 호출부에서 alert insert와 함께 하나의
    트랜잭션으로 묶어 원자적으로 커밋해야 한다."""
    with conn.cursor() as cur:
        cur.execute(
            """INSERT INTO ops.stockout_state (station_id, consecutive_zero_count, streak_started_at, updated_at)
               VALUES (%s, %s, %s, now())
               ON CONFLICT (station_id) DO UPDATE SET
                   consecutive_zero_count = EXCLUDED.consecutive_zero_count,
                   streak_started_at = EXCLUDED.streak_started_at,
                   updated_at = now()""",
            (station_id, count, streak_started_at),
        )


def _insert_alert_no_commit(conn, station_id: str, detail: str, streak_started_at: str) -> None:
    """커밋하지 않는 내부 버전. 유니크 키를 '연속 구간이 시작된 시각'으로
    고정해, 같은 구간에 대해 여러 번 시도해도(재처리 포함) 중복을 막는다."""
    with conn.cursor() as cur:
        cur.execute(
            """INSERT INTO ops.realtime_alerts (alert_type, station_id, detail, detected_at)
               VALUES ('out_of_bikes', %s, %s, %s)
               ON CONFLICT (alert_type, station_id, detected_at) DO NOTHING""",
            (station_id, detail, streak_started_at),
        )


def update_state_and_maybe_alert(
    conn, station_id: str, count: int, streak_started_at: str | None,
    threshold: int, detail: str | None,
) -> None:
    """state update와(필요시) alert insert를 하나의 트랜잭션으로 묶어 커밋한다.
    이 함수 도중 죽으면 둘 다 반영 안 된 상태로 롤백되므로, 재처리 시
    "state만 있고 alert는 없는" 불일치 상태가 생기지 않는다."""
    try:
        _upsert_state_no_commit(conn, station_id, count, streak_started_at)
        if count >= threshold and detail is not None:
            _insert_alert_no_commit(conn, station_id, detail, streak_started_at)
        conn.commit()
    except Exception:
        conn.rollback()
        raise


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--bootstrap-servers", default="localhost:9092")
    parser.add_argument("--topic", default="station-snapshots")
    parser.add_argument("--group-id", default="stockout-detector")
    parser.add_argument("--dsn", default="host=localhost dbname=seoulbikepulse user=postgres password=postgres")
    parser.add_argument("--threshold", type=int, default=3, help="연속 관측 횟수 임계치")
    args = parser.parse_args()

    consumer = KafkaConsumer(
        args.topic,
        bootstrap_servers=args.bootstrap_servers,
        group_id=args.group_id,
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        auto_offset_reset="earliest",
        enable_auto_commit=False,
    )

    conn = psycopg.connect(args.dsn)

    print("[consumer] stockout detector started")
    for msg in consumer:
        s = msg.value
        station_id = s.get("stationId")
        polled_at = s.get("polled_at")  # 이 스냅샷이 실제로 관측된 시각 (producer가 기록)

        try:
            parking = int(s.get("parkingBikeTotCnt") or -1)
        except ValueError:
            consumer.commit()
            continue

        count, streak_started_at = get_state(conn, station_id)

        if parking == 0:
            if count == 0:
                # 이번이 연속 구간의 첫 관측 -> 이 시각을 구간의 시작으로 고정한다.
                streak_started_at = polled_at
            count += 1

            # count == threshold가 아니라 >= threshold: 트랜잭션 실패 등으로
            # 이 시점을 한 번 놓쳐도, 다음 관측(count가 threshold를 넘은 상태)에서
            # 여전히 alert 조건을 만족시켜 완전히 유실되지 않는다.
            detail = None
            if count >= args.threshold:
                detail = f"{args.threshold}회 연속 자전거 0대 관측 (구간 시작: {streak_started_at})"

            update_state_and_maybe_alert(conn, station_id, count, streak_started_at, args.threshold, detail)

            if detail is not None:
                print(f"[ALERT] out_of_bikes station={station_id} streak_started_at={streak_started_at}")
        else:
            if count > 0:
                update_state_and_maybe_alert(conn, station_id, 0, None, args.threshold, None)

        consumer.commit()


if __name__ == "__main__":
    main()