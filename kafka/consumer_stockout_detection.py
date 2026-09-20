"""
Kafka Consumer — 실시간 재고 고갈(자전거 0대 지속) 탐지.

배치 파이프라인(dim_station/fact_station_hourly)은 시간 단위 집계라 정확하지만
"지금 당장 자전거가 없다"는 것을 아는 데는 최대 1시간까지 지연될 수 있다.
반면 이 컨슈머는 폴링 주기(수십 초~1분)마다 즉시 감지한다.

탐지 규칙:
    같은 대여소가 연속 N회(기본 3회) 관측에서 parkingBikeTotCnt == 0 이면
    '재고 고갈'로 판단해 알림을 적재한다.

주의(수정 이력): 초기 버전은 두 가지 결함이 있었다.
    1. consecutive_zero 상태가 Python 프로세스 메모리(defaultdict)에만 있어,
       consumer가 재시작되면 "몇 번 연속 0이었는지" 카운트가 사라졌다.
    2. ops.realtime_alerts의 UNIQUE (alert_type, station_id, detected_at)가
       detected_at=now()로 매번 다른 값이 들어가 사실상 중복 방지 역할을
       하지 못했다. DB write 성공 후 offset commit 전에 죽으면 재처리 시
       또 다른 timestamp로 중복 alert가 쌓일 수 있었다.
지금은 두 상태(연속 카운트, 마지막 알림을 보낸 연속 구간의 시작 시각) 모두
ops.stockout_state 테이블에 저장해 consumer 재시작에도 살아남고, alert의
유니크 키를 "이 연속 관측 구간이 시작된 시각"으로 삼아 같은 구간에 대해
중복 alert가 절대 생기지 않도록 했다.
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


def upsert_state(conn, station_id: str, count: int, streak_started_at: str | None) -> None:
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
    conn.commit()


def insert_alert(conn, station_id: str, detail: str, streak_started_at: str) -> None:
    """유니크 키를 '이 연속 관측 구간이 시작된 시각'으로 고정한다.
    같은 구간(streak_started_at)에 대해 여러 번 시도해도(재처리 포함),
    ON CONFLICT가 실제로 중복을 막는다 — now()를 쓰지 않기 때문이다."""
    with conn.cursor() as cur:
        cur.execute(
            """INSERT INTO ops.realtime_alerts (alert_type, station_id, detail, detected_at)
               VALUES ('out_of_bikes', %s, %s, %s)
               ON CONFLICT (alert_type, station_id, detected_at) DO NOTHING""",
            (station_id, detail, streak_started_at),
        )
    conn.commit()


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
            upsert_state(conn, station_id, count, streak_started_at)

            if count == args.threshold:
                insert_alert(
                    conn, station_id,
                    f"{args.threshold}회 연속 자전거 0대 관측 (구간 시작: {streak_started_at})",
                    streak_started_at,
                )
                print(f"[ALERT] out_of_bikes station={station_id} streak_started_at={streak_started_at}")
        else:
            if count > 0:
                upsert_state(conn, station_id, 0, None)

        consumer.commit()


if __name__ == "__main__":
    main()