"""
Kafka Producer — 대여소 스냅샷을 짧은 주기(예: 1분)로 폴링하며 발행.

실제 API는 push 방식이 아니므로, '폴링 + 발행'을 반복하는 것 자체가
이 도메인에서 실시간 스트림을 만드는 방법이다. station_id를 key로 사용해
같은 대여소의 연속된 스냅샷이 항상 같은 파티션에 들어가도록 한다
(consumer가 연속 관측을 판단해야 하므로 순서 보장이 중요하다).

Data Contract 검증(ingestion/data_contract.py)을 collect_snapshot.py(Batch)와
동일한 모듈로 공유한다. 두 경로가 각자 다른 검증 규칙을 갖게 되면 시간이 지나며
서로 달라지는 "contract drift"가 생기므로, 검증 로직은 이 한 곳(data_contract.py)에만
존재해야 한다. 계약을 위반한 레코드는 Kafka로 발행되지 않고 ops.contract_violations에만
기록된다 — 실시간 이상탐지(consumer)가 애초에 구조가 깨진 데이터를 받는 일이 없게 한다.

주의(수정 이력): 초기 버전은 API 원본 필드만 그대로 Kafka에 실어 보내, 각 스냅샷이
"언제 관측됐는지"를 나타내는 polled_at 필드가 아예 없었다. 그 결과 consumer
(consumer_stockout_detection.py)가 재고 고갈 연속 구간의 시작 시각을 알 수 없어
streak_started_at이 항상 None으로 기록되는 문제가 있었다. 지금은 Kafka로 보내기
직전에 이 iteration의 실제 폴링 시각을 명시적으로 채워 넣는다.

ADDITIVE_CHANGE(계약에 없던 새 필드 발견)도 초기 버전에서는 print()로만 남겼으나,
collect_snapshot.py와 동일하게 ops.contract_violations에 영속적으로 기록해
컨테이너 로그가 사라져도 스키마 변화 이력이 남도록 했다.
"""
from __future__ import annotations

import argparse
import json
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

from kafka import KafkaProducer

sys.path.append(str(Path(__file__).resolve().parent.parent / "ingestion"))
from data_contract import validate_batch
from seoul_bike_client import fetch_all_stations


def record_violations(dsn: str, pipeline: str, violations: list[dict]) -> None:
    """Data Contract 위반을 ops.contract_violations에 기록한다.
    collect_snapshot.py와 동일한 로직 — 두 경로가 같은 방식으로 기록해야
    나중에 pipeline별 위반 추이를 일관되게 비교할 수 있다."""
    if not violations:
        return

    import psycopg

    conn = psycopg.connect(dsn)
    try:
        with conn.cursor() as cur:
            for v in violations:
                cur.execute(
                    """INSERT INTO ops.contract_violations
                       (source, pipeline, violation_type, field_name, error_message, raw_payload)
                       VALUES (%s, %s, %s, %s, %s, %s)""",
                    (
                        "seoul_bike_api", pipeline, v["violation_type"],
                        v["field_name"], v["error_message"], json.dumps(v["raw_payload"], ensure_ascii=False),
                    ),
                )
        conn.commit()
    finally:
        conn.close()


def record_additive_change(dsn: str, pipeline: str, new_fields: list[str]) -> None:
    """계약에 없던 새 필드 발견(ADDITIVE_CHANGE)을 ops.contract_violations에 기록한다.
    collect_snapshot.py와 동일한 로직 — 두 경로 모두 스키마 변화를 관측 가능하게 남긴다."""
    if not new_fields:
        return

    import psycopg

    conn = psycopg.connect(dsn)
    try:
        with conn.cursor() as cur:
            cur.execute(
                """INSERT INTO ops.contract_violations
                   (source, pipeline, violation_type, field_name, error_message, raw_payload)
                   VALUES (%s, %s, 'ADDITIVE_CHANGE', %s, %s, %s)""",
                (
                    "seoul_bike_api", pipeline, ",".join(new_fields),
                    f"계약에 없던 새 필드 {len(new_fields)}개 발견 (통과시킴)",
                    json.dumps({"new_fields": new_fields}, ensure_ascii=False),
                ),
            )
        conn.commit()
    finally:
        conn.close()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--bootstrap-servers", default="localhost:9092")
    parser.add_argument("--topic", default="station-snapshots")
    parser.add_argument("--interval-sec", type=float, default=5.0, help="폴링 주기 (실제 운영에서는 60초 권장)")
    parser.add_argument("--iterations", type=int, default=20)
    parser.add_argument("--api-key", default=None)
    parser.add_argument("--live", action="store_true")
    parser.add_argument("--dsn", default=None, help="지정하면 계약 위반을 ops.contract_violations에 기록한다")
    args = parser.parse_args()

    producer = KafkaProducer(
        bootstrap_servers=args.bootstrap_servers,
        value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8") if k else None,
        acks="all",
    )

    for i in range(args.iterations):
        raw_stations, list_total_count = fetch_all_stations(api_key=args.api_key, test_mode=not args.live)

        # Batch(collect_snapshot.py)와 동일하게, Kafka로 보내기 전에 계약을 검증한다.
        contract_result = validate_batch(raw_stations)
        if contract_result["violation_count"] > 0:
            print(
                f"[data_contract] {contract_result['violation_count']}건 계약 위반 발견 "
                f"(전체 {contract_result['total']}건 중) -> Kafka 미발행, ops.contract_violations에 기록"
            )
            if args.dsn:
                record_violations(args.dsn, pipeline="kafka", violations=contract_result["violations"])
        if contract_result["additive_fields_seen"]:
            print(f"[data_contract] 새 필드 발견(ADDITIVE_CHANGE, 통과시킴): {contract_result['additive_fields_seen']}")
            if args.dsn:
                record_additive_change(args.dsn, pipeline="kafka", new_fields=contract_result["additive_fields_seen"])

        stations = contract_result["valid_rows"]

        # partial snapshot 탐지 (collect_snapshot.py와 동일한 로직).
        if list_total_count > 0:
            received_ratio = len(raw_stations) / list_total_count
            if received_ratio < 0.9:
                print(
                    f"[completeness] 경고: API가 보고한 전체 {list_total_count}건 중 "
                    f"{len(raw_stations)}건만 수신됨 (비율 {received_ratio:.1%}) -> partial snapshot 의심"
                )

        # 각 스냅샷이 실제로 폴링된 시각을 명시적으로 채운다.
        polled_at = datetime.now(timezone.utc).isoformat()
        for s in stations:
            s["polled_at"] = polled_at
            s["list_total_count"] = list_total_count

        for s in stations:
            producer.send(args.topic, key=s.get("stationId"), value=s)
        producer.flush()
        print(f"[producer] iteration={i+1} sent={len(stations)} stations")
        time.sleep(args.interval_sec)

        # Batch(collect_snapshot.py)와 동일하게, Kafka로 보내기 전에 계약을 검증한다.
        # 계약을 위반한 레코드는 Kafka에 발행되지 않는다 — consumer(재고 고갈 탐지)가
        # 구조가 깨진 데이터를 받아 오탐지/에러를 내는 것을 원천 차단한다.
        contract_result = validate_batch(raw_stations)
        if contract_result["violation_count"] > 0:
            print(
                f"[data_contract] {contract_result['violation_count']}건 계약 위반 발견 "
                f"(전체 {contract_result['total']}건 중) -> Kafka 미발행, ops.contract_violations에 기록"
            )
            if args.dsn:
                record_violations(args.dsn, pipeline="kafka", violations=contract_result["violations"])
        if contract_result["additive_fields_seen"]:
            print(f"[data_contract] 새 필드 발견(ADDITIVE_CHANGE, 통과시킴): {contract_result['additive_fields_seen']}")
            if args.dsn:
                record_additive_change(args.dsn, pipeline="kafka", new_fields=contract_result["additive_fields_seen"])

        stations = contract_result["valid_rows"]

        # 각 스냅샷이 실제로 폴링된 시각을 명시적으로 채운다. 이 값이 없으면
        # consumer가 "연속 관측 구간이 언제 시작됐는지"를 알 수 없어
        # streak_started_at이 항상 None이 되는 문제가 있었다.
        polled_at = datetime.now(timezone.utc).isoformat()
        for s in stations:
            s["polled_at"] = polled_at

        for s in stations:
            producer.send(args.topic, key=s.get("stationId"), value=s)
        producer.flush()
        print(f"[producer] iteration={i+1} sent={len(stations)} stations")
        time.sleep(args.interval_sec)


if __name__ == "__main__":
    main()