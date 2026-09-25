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

주의(수정 이력, 2차): 이전 버전은 --live 여부와 무관하게 polled_at을 항상
"date+hour(logical)"로 채웠다. 이 API는 과거 시점 조회를 지원하지 않는다는 것이
이 프로젝트의 핵심 전제인데, live=True인 상태로 Airflow catchup이 과거
logical_date를 실행하면 "지금 호출한 API 응답"을 "과거 시각에 관측한 것"처럼
기록해 과거 데이터를 사실상 위조하게 되는 문제가 있었다.
지금은 (1) observed_at(API를 실제로 호출한 현재 시각)과 scheduled_for(Airflow가
의도한 논리적 배치 시각)를 분리해서 각각 기록하고, (2) live=True인데
scheduled_for가 관측 시각(observed_at)보다 1시간 이상 과거라면 명시적으로
에러를 내서 이 위조 상황 자체를 차단한다. fixture 모드(live=False)는 애초에
"논리적 시각의 값을 시뮬레이션한다"는 게 목적이므로 이 제약을 적용하지 않는다.
"""
from __future__ import annotations

import argparse
import json
import random
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

sys.path.append(str(Path(__file__).resolve().parent))
from data_contract import validate_batch
from seoul_bike_client import fetch_all_stations


class LiveCatchupNotAllowedError(Exception):
    """live 모드에서 과거 logical_date로 API를 호출하려 할 때 발생한다.
    이 API는 과거 시점 조회를 지원하지 않으므로, 현재 응답을 과거 시각인 것처럼
    기록하는 것은 데이터를 위조하는 것과 같다."""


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
            varied.append(s)
            continue

        if rack <= 0:
            varied.append(s)
            continue

        if parking < 0 or parking > rack:
            varied.append(s)
            continue

        if is_morning_rush:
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


def collect_snapshot(
    date: str, hour: int, out_dir: str, api_key: str | None, live: bool, dsn: str | None = None,
) -> Path:
    # observed_at: API를 실제로 호출하는 이 순간의 현재 시각.
    # scheduled_for: Airflow가 이 태스크에 부여한 논리적 배치 시각(date+hour).
    observed_at = datetime.now(timezone.utc)
    scheduled_for = datetime.strptime(f"{date} {hour:02d}:00:00", "%Y-%m-%d %H:%M:%S").replace(tzinfo=timezone.utc)

    if live and scheduled_for < observed_at - timedelta(hours=1):
        raise LiveCatchupNotAllowedError(
            f"live 모드에서 과거 logical_date(scheduled_for={scheduled_for.isoformat()})로 실행할 수 없습니다. "
            f"이 API는 과거 시점 조회를 지원하지 않으므로, 지금(observed_at={observed_at.isoformat()}) "
            "호출한 응답을 과거 시각인 것처럼 기록하면 데이터가 위조됩니다."
        )

    raw_stations, list_total_count = fetch_all_stations(api_key=api_key, test_mode=not live)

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
        if dsn:
            record_additive_change(dsn, pipeline="batch", new_fields=contract_result["additive_fields_seen"])

    stations = contract_result["valid_rows"]

    # partial snapshot 탐지: API가 스스로 보고한 전체 개수(list_total_count) 대비
    # 실제로 계약을 통과한 건수가 크게 부족하면, "그 시간이 존재하는가"만으로는
    # 알 수 없는 심각한 부분 장애(예: 페이지네이션 중간 실패)일 수 있다.
    if list_total_count > 0:
        received_ratio = len(raw_stations) / list_total_count
        if received_ratio < 0.9:
            print(
                f"[completeness] 경고: API가 보고한 전체 {list_total_count}건 중 "
                f"{len(raw_stations)}건만 수신됨 (비율 {received_ratio:.1%}) -> partial snapshot 의심"
            )

    if not live:
        stations = simulate_hourly_variation(stations, hour, seed=hash(date) % 10_000)

    out_path = Path(out_dir) / f"dt={date}" / f"hour={hour:02d}" / "stations.jsonl"
    out_path.parent.mkdir(parents=True, exist_ok=True)
    with out_path.open("w", encoding="utf-8") as f:
        for s in stations:
            row = dict(s)
            row["polled_at"] = scheduled_for.isoformat()
            row["observed_at"] = observed_at.isoformat()
            row["batch_dt"] = date
            row["batch_hour"] = hour
            row["list_total_count"] = list_total_count  # completeness 검증을 위해 각 레코드에 함께 기록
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