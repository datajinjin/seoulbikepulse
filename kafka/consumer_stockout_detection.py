"""
Kafka Consumer — 실시간 재고 고갈(자전거 0대 지속) 탐지.

배치 파이프라인(dim_station/fact_station_hourly)은 시간 단위 집계라 정확하지만
"지금 당장 자전거가 없다"는 것을 아는 데는 최대 1시간까지 지연될 수 있다.
반면 이 컨슈머는 폴링 주기(수십 초~1분)마다 즉시 감지한다 — 이것이
StreamLedger와 동일하게 이 프로젝트에서도 Batch/Near-real-time을 분리한 핵심 근거다.
(주의: 이 API는 push 이벤트를 지원하지 않으므로 이 컨슈머는 '진짜 스트리밍'이 아니라
1분 폴링 결과를 Kafka로 흘려보내는 near-real-time 파이프라인이다 — docs/architecture.md 참고.)

탐지 규칙:
    같은 대여소가 연속 N회(기본 3회) 관측에서 parkingBikeTotCnt == 0 이면
    '재고 고갈'로 판단해 알림을 적재한다.
"""
from __future__ import annotations

import argparse
import json
from collections import defaultdict

import psycopg
from kafka import KafkaConsumer


def insert_alert(dsn: str, station_id: str, detail: str) -> None:
    conn = psycopg.connect(dsn)
    with conn.cursor() as cur:
        cur.execute(
            """INSERT INTO ops.realtime_alerts (alert_type, station_id, detail)
               VALUES ('out_of_bikes', %s, %s) ON CONFLICT DO NOTHING""",
            (station_id, detail),
        )
    conn.commit()
    conn.close()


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

    consecutive_zero: dict[str, int] = defaultdict(int)

    print("[consumer] stockout detector started")
    for msg in consumer:
        s = msg.value
        station_id = s.get("stationId")
        try:
            parking = int(s.get("parkingBikeTotCnt") or -1)
        except ValueError:
            consumer.commit()
            continue

        if parking == 0:
            consecutive_zero[station_id] += 1
            if consecutive_zero[station_id] == args.threshold:
                insert_alert(args.dsn, station_id, f"{args.threshold}회 연속 자전거 0대 관측")
                print(f"[ALERT] out_of_bikes station={station_id}")
        else:
            consecutive_zero[station_id] = 0

        consumer.commit()


if __name__ == "__main__":
    main()
