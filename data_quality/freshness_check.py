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

주의(수정 이력): 초기 버전에서는 "관측된 시간(observed_hours)의 min~max 사이"만
검사했다. 이 방식에는 두 가지 치명적인 구멍이 있었다:
    1. 하루 전체가 실패해서 observed_hours가 비어있으면, 검사할 범위 자체가
       없어서 recoverable=[], unrecoverable=[]을 반환해 "결측 없음"과
       구분되지 않았다 (가장 심각한 장애를 놓치는 역설).
    2. min~max "관측된 범위 안"만 보기 때문에, 가장 최근 시간대(예: 9시)가
       통째로 누락되면 관측된 최댓값(hi)이 8이 되어 9시 결측을 원천적으로
       발견할 수 없었다.
지금은 "지금이 언제인지"를 기준으로 "있어야 하는 시간대(expected_hours)"를
먼저 계산하고, 그것을 실제 관측된 시간과 차집합해서 결측을 찾는다. 이 방식은
observed_hours가 완전히 비어 있어도, 그리고 최신 시간대가 누락돼도 정확히
결측을 발견한다.
"""
from __future__ import annotations

import argparse
import json
import sys
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import psycopg

KST = ZoneInfo("Asia/Seoul")


def compute_expected_hours(date: str, now: datetime | None = None) -> list[int]:
    """해당 날짜(date)에 '지금 시점 기준으로 이미 지나갔어야 하는' 배치 시간대 목록을 계산한다.

    - 오늘이 date보다 이후 날짜라면, 그날의 0~23시가 전부 기대 대상이다.
    - date가 오늘이라면, 현재 시각(KST) 이전에 이미 지나간 시(hour)까지만 기대한다
      (아직 오지 않은 미래 시간대를 '결측'으로 오판하지 않기 위함).
    - date가 미래 날짜라면 기대 시간대는 없다(빈 리스트).
    """
    now = now or datetime.now(KST)
    target_date = datetime.strptime(date, "%Y-%m-%d").replace(tzinfo=KST).date()

    if target_date < now.date():
        return list(range(24))
    if target_date > now.date():
        return []
    # target_date == 오늘: 현재 시(now.hour) 이전까지만 "이미 지나간 시간대"로 본다.
    # 현재 진행 중인 시(now.hour)는 아직 배치가 끝나지 않았을 수 있으므로 기대 대상에서 뺀다.
    return list(range(now.hour))


def find_gaps(dsn: str, date: str, raw_dir: str = "./data/raw", now: datetime | None = None) -> dict:
    conn = psycopg.connect(dsn)
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT DISTINCT batch_hour FROM raw.station_snapshots WHERE batch_dt = %s ORDER BY batch_hour",
                (date,),
            )
            observed_hours = {r[0] for r in cur.fetchall()}
    finally:
        conn.close()

    expected_hours = compute_expected_hours(date, now=now)
    missing = sorted(set(expected_hours) - observed_hours)

    recoverable, unrecoverable = [], []
    for hour in missing:
        raw_file = Path(raw_dir) / f"dt={date}" / f"hour={hour:02d}" / "stations.jsonl"
        if raw_file.exists():
            recoverable.append(hour)
        else:
            unrecoverable.append(hour)

    return {"date": date, "expected_hours": expected_hours, "recoverable": recoverable, "unrecoverable": unrecoverable}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--dsn", default="host=localhost dbname=seoulbikepulse user=postgres password=postgres")
    parser.add_argument("--date", required=True)
    parser.add_argument("--raw-dir", default="./data/raw")
    parser.add_argument("--json", action="store_true")
    args = parser.parse_args()

    result = find_gaps(args.dsn, args.date, args.raw_dir)
    has_gap = bool(result["recoverable"] or result["unrecoverable"])

    if args.json:
        print(json.dumps(result))
    else:
        if result["recoverable"]:
            print(f"[freshness_check] {args.date}: 재생 가능한 결측 -> {result['recoverable']} (raw 원본 존재, 재적재로 복구)")
        if result["unrecoverable"]:
            print(f"[freshness_check] {args.date}: 영구 결측 -> {result['unrecoverable']} (raw 원본 없음, 복구 불가)")
        if not has_gap:
            print(f"[freshness_check] {args.date}: 결측 없음 (기대 시간대: {result['expected_hours']})")

    sys.exit(1 if has_gap else 0)


if __name__ == "__main__":
    main()