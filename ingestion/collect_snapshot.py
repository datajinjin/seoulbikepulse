"""
대여소 스냅샷 수집기 (Airflow의 'collect_snapshot' 태스크에서 호출됨).

실제 운영에서는 이 스크립트가 매시 정각(cron)에 API를 호출해 그 순간의 스냅샷을 저장한다.
이 프로젝트에서는 fixture 기반으로 '하루 24시간 폴링'을 시뮬레이션하기 위해,
기준 스냅샷에 시간대별로 자연스러운 변동(rush hour에 대여소 소진 등)을 주어
여러 개의 시간별 스냅샷을 생성한다.

Data Contract 검증(ingestion/data_contract.py)을 API 응답을 받은 직후, 어떤 다운스트림
가공(시간대 변동 시뮬레이션 포함)보다도 먼저 적용한다. 이 계약을 통과하지 못한
레코드(BREAKING_CHANGE)는 raw 파일에 절대 쓰이지 않고 ops.contract_violations에만
기록된다 — kafka/producer.py도 동일한 계약 모듈을 공유해 두 경로의 검증 규칙이
시간이 지나며 어긋나는 것을 막는다.
"""
from __future__ import annotations

import argparse
import json
import random
from datetime import datetime, timezone
from pathlib import Path

import sys
sys.path.append(str(Path(__file__).resolve().parent))
from seoul_bike_client import fetch_all_stations  # noqa: E402
from data_contract import validate_batch  # noqa: E402


def simulate_hourly_variation(stations: list[dict], hour: int, seed: int) -> list[dict]:
    """출퇴근 시간대(rush hour)에는 특정 대여소가 자전거 부족/포화 상태가 되는 패턴을 재현한다.
    이는 Near-real-time 이상탐지("재고 고갈")를 의미 있게 만들기 위한 시뮬레이션이다."""
    rng = random.Random(seed * 1000 + hour)
    is_morning_rush = hour in (7, 8, 9)
    is_evening_rush = hour in (18, 19, 20)

    varied = []
    for s in stations:
        s = dict(s)
        try:
            rack = int(s.get("rackTotCnt") or 0)
            parking = int(s.get("parkingBikeTotCnt") or 0)
        except ValueError:
            varied.append(s)  # 원본 이상값(빈 문자열 등)은 그대로 통과시켜 품질검증 단계에서 잡히게 한다
            continue

        if rack <= 0:
            varied.append(s)
            continue

        # 원본 fixture에 의도적으로 주입한 이상값(음수/초과값)은 상류 시스템의 지속적인 버그를
        # 재현하는 것이므로, 시간대 변동 로직으로 '고쳐버리지' 않고 그대로 유지한다.
        if parking < 0 or parking > rack:
            varied.append(s)
            continue

        if is_morning_rush:
            # 출근 시간: 주거지 대여소는 자전거가 빠짐 (역 방향 대여소는 반대) -> 단순화해 전반적으로 감소 편향
            delta = rng.randint(-rack, 2)
        elif is_evening_rush:
            delta = rng.randint(-2, rack)
        else:
            delta = rng.randint(-3, 3)

        new_parking = max(0, min(rack, parking + delta))
        s["parkingBikeTotCnt"] = str(new_parking)
        s["shared"] = str(round(new_parking / rack * 100, 1))
        varied.append(s)
    return varied


def record_violations(dsn: str, pipeline: str, violations: list[dict]) -> None:
    """Data Contract 위반을 ops.contract_violations에 기록한다.
    quarantine.quarantine_snapshots(값의 타당성 위반)와는 별도의 테이블이다 —
    이건 '구조를 믿을 수 없는' 경우이기 때문이다."""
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


def collect_snapshot(
    date: str, hour: int, out_dir: str, api_key: str | None, live: bool, dsn: str | None = None,
) -> Path:
    raw_stations = fetch_all_stations(api_key=api_key, test_mode=not live)

    # Data Contract 검증: 다운스트림 가공(시간대 시뮬레이션)보다 먼저 적용한다.
    # API 응답 그 자체의 구조를 검증하는 것이 목적이라, 시뮬레이션으로 값이 바뀌기 전에 걸러야 한다.
    contract_result = validate_batch(raw_stations)
    if contract_result["violation_count"] > 0:
        print(
            f"[data_contract] {contract_result['violation_count']}건 계약 위반 발견 "
            f"(전체 {contract_result['total']}건 중) -> downstream 전파 차단, ops.contract_violations에 기록"
        )
        if dsn:
            record_violations(dsn, pipeline="batch", violations=contract_result["violations"])
    if contract_result["additive_fields_seen"]:
        print(f"[data_contract] 새 필드 발견(ADDITIVE_CHANGE, 통과시킴): {contract_result['additive_fields_seen']}")

    stations = contract_result["valid_rows"]

    if not live:
        stations = simulate_hourly_variation(stations, hour, seed=hash(date) % 10_000)

    polled_at = datetime.strptime(f"{date} {hour:02d}:00:00", "%Y-%m-%d %H:%M:%S").replace(tzinfo=timezone.utc)

    out_path = Path(out_dir) / f"dt={date}" / f"hour={hour:02d}" / "stations.jsonl"
    out_path.parent.mkdir(parents=True, exist_ok=True)
    with out_path.open("w", encoding="utf-8") as f:
        for s in stations:
            row = dict(s)
            row["polled_at"] = polled_at.isoformat()
            row["batch_dt"] = date
            row["batch_hour"] = hour
            f.write(json.dumps(row, ensure_ascii=False) + "\n")

    return out_path


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--date", required=True)
    parser.add_argument("--hour", type=int, required=True)
    parser.add_argument("--out-dir", default="./data/raw")
    parser.add_argument("--api-key", default=None)
    parser.add_argument("--live", action="store_true")
    parser.add_argument("--dsn", default=None, help="지정하면 계약 위반을 ops.contract_violations에 기록한다")
    args = parser.parse_args()

    path = collect_snapshot(args.date, args.hour, args.out_dir, args.api_key, args.live, args.dsn)
    print(f"[collect_snapshot] date={args.date} hour={args.hour} -> {path}")


if __name__ == "__main__":
    main()