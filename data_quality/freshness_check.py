"""
Freshness Monitor — 결측 구간을 '재생 가능(raw 원본 존재)'과
'영구 결측(raw 원본 자체가 없음)'으로 구분해서 탐지한다.

이 API는 과거 시점 데이터를 조회하는 기능이 없다. 따라서 결측을 발견했다고
API를 다시 호출해 그 시간대의 값을 지어내는 것은 데이터 정합성을 해친다.
대신:
    - raw 원본 파일(JSONL)이 이미 디스크에 존재하는데 Postgres에는 없다면
      -> 이건 '적재 단계에서만 실패한 것'이므로 원본을 그대로 재생(replay)해서
        복구할 수 있다 (recoverable).
    - raw 원본 파일 자체가 없다면
      -> 그 시각의 API 응답은 영원히 손실된 것이다 (unrecoverable).

주의(수정 이력, 1차): 초기 버전에서는 "관측된 시간(observed_hours)의 min~max 사이"만
검사했다. 지금은 "지금이 언제인지"를 기준으로 "있어야 하는 시간대(expected_hours)"를
먼저 계산하고, 그것을 실제 관측된 시간과 차집합해서 결측을 찾는다.

주의(수정 이력, 2차): expected_hours 방식도 "그 시간이 존재하는가"만 확인했다.
예를 들어 2,734개 대여소가 있어야 하는데 API 페이지네이션이 중간에 실패해
70개만 들어와도, 그 시간대는 DB에 행이 하나라도 있으므로 "정상(fresh)"으로
판정됐다. 지금은 raw.station_snapshots에 함께 저장된 list_total_count
(API가 스스로 보고하는 전체 대여소 수)와 실제 저장된 행 수를 비교해,
그 비율이 임계치(기본 90%) 미만이면 'partial'로 별도 분류한다.

주의(수정 이력, 3차): compute_expected_hours의 "지금"을 KST로 계산하고 있었다.
그런데 Airflow의 logical_date/batch_dt/batch_hour는 DAG의 default_timezone
설정과 무관하게 항상 UTC로 처리된다는 것을 airflow tasks render로 실제 확인했다.
"지금"(KST)과 "batch_dt/batch_hour"(UTC) 기준이 서로 달라, 날짜 경계 부근에서
최대 9시간의 판정 오차가 생길 수 있는 문제였다. 지금은 date/batch_hour와 동일한
기준(UTC)으로 "지금"을 계산한다. 이 프로젝트의 모든 시각(logical_date,
scheduled_for, batch_dt/batch_hour)은 UTC를 기준으로 한다는 것을 명확히 한다.
"""
from __future__ import annotations

import argparse
import json
import sys
from datetime import datetime, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

import psycopg

KST = ZoneInfo("Asia/Seoul")

# 이 비율 미만으로 수신되면 "완전하지 않다"고 판단한다. 90%는 임의의 기준값이며,
# 실제 운영에서는 API의 정상 변동폭(대여소 신규개설/일시제외 등)을 고려해 조정해야 한다.
COMPLETENESS_THRESHOLD = 0.9


def compute_expected_hours(date: str, now: datetime | None = None) -> list[int]:
    """해당 날짜(date, UTC 기준)에 '지금 시점 기준으로 이미 지나갔어야 하는' 배치
    시간대 목록을 계산한다.

    - 오늘이 date보다 이후 날짜라면, 그날의 0~23시가 전부 기대 대상이다.
    - date가 오늘이라면, 현재 시각(UTC) 이전에 이미 지나간 시(hour)까지만 기대한다
      (아직 오지 않은 미래 시간대를 '결측'으로 오판하지 않기 위함).
    - date가 미래 날짜라면 기대 시간대는 없다(빈 리스트).
    """
    now = now or datetime.now(timezone.utc)
    target_date = datetime.strptime(date, "%Y-%m-%d").replace(tzinfo=timezone.utc).date()

    if target_date < now.date():
        return list(range(24))
    if target_date > now.date():
        return []
    return list(range(now.hour))


def check_completeness(conn, date: str, hour: int) -> dict | None:
    """해당 시간대의 실제 수신 건수와 API가 보고한 list_total_count를 비교한다.
    partial(불완전)로 판단되면 상세 정보를 담은 dict를, 정상이면 None을 반환한다."""
    with conn.cursor() as cur:
        cur.execute(
            """SELECT count(*), max(list_total_count)
               FROM raw.station_snapshots
               WHERE batch_dt = %s AND batch_hour = %s""",
            (date, hour),
        )
        actual_count, list_total_count = cur.fetchone()

    if not list_total_count or list_total_count <= 0:
        # list_total_count 자체가 없으면(구버전 데이터 등) completeness 검증을 건너뛴다 —
        # 정보가 없는 것을 "불완전하다"고 오판하면 안 되기 때문이다.
        return None

    ratio = actual_count / list_total_count
    if ratio < COMPLETENESS_THRESHOLD:
        return {
            "hour": hour,
            "actual_count": actual_count,
            "list_total_count": list_total_count,
            "ratio": round(ratio, 4),
        }
    return None


def find_gaps(dsn: str, date: str, raw_dir: str = "./data/raw", now: datetime | None = None) -> dict:
    conn = psycopg.connect(dsn)
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT DISTINCT batch_hour FROM raw.station_snapshots WHERE batch_dt = %s ORDER BY batch_hour",
                (date,),
            )
            observed_hours = {r[0] for r in cur.fetchall()}

        expected_hours = compute_expected_hours(date, now=now)
        missing = sorted(set(expected_hours) - observed_hours)

        recoverable, unrecoverable = [], []
        for hour in missing:
            raw_file = Path(raw_dir) / f"dt={date}" / f"hour={hour:02d}" / "stations.jsonl"
            if raw_file.exists():
                recoverable.append(hour)
            else:
                unrecoverable.append(hour)

        # completeness 검증: "존재하는" 시간대(missing이 아닌 expected_hours)에 대해서만
        # 수행한다 — 애초에 없는 시간대는 이미 recoverable/unrecoverable로 분류됐다.
        partial = []
        for hour in sorted(set(expected_hours) - set(missing)):
            issue = check_completeness(conn, date, hour)
            if issue is not None:
                partial.append(issue)
    finally:
        conn.close()

    return {
        "date": date,
        "expected_hours": expected_hours,
        "recoverable": recoverable,
        "unrecoverable": unrecoverable,
        "partial": partial,
    }


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--dsn", default="host=localhost dbname=seoulbikepulse user=postgres password=postgres")
    parser.add_argument("--date", required=True)
    parser.add_argument("--raw-dir", default="./data/raw")
    parser.add_argument("--json", action="store_true")
    args = parser.parse_args()

    result = find_gaps(args.dsn, args.date, args.raw_dir)
    has_gap = bool(result["recoverable"] or result["unrecoverable"] or result["partial"])

    if args.json:
        print(json.dumps(result))
    else:
        if result["recoverable"]:
            print(f"[freshness_check] {args.date}: 재생 가능한 결측 -> {result['recoverable']} (raw 원본 존재, 재적재로 복구)")
        if result["unrecoverable"]:
            print(f"[freshness_check] {args.date}: 영구 결측 -> {result['unrecoverable']} (raw 원본 없음, 복구 불가)")
        if result["partial"]:
            for p in result["partial"]:
                print(
                    f"[freshness_check] {args.date} {p['hour']}시: partial snapshot 의심 "
                    f"(실제 {p['actual_count']}건 / API 보고 {p['list_total_count']}건, 비율 {p['ratio']:.1%})"
                )
        if not has_gap:
            print(f"[freshness_check] {args.date}: 결측 없음 (기대 시간대: {result['expected_hours']})")

    sys.exit(1 if has_gap else 0)


if __name__ == "__main__":
    main()