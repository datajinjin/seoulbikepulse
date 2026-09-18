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
        재수집을 시도해도 그건 '지금 이 순간의 값'을 그 시각인 것처럼
        속이는 것이므로, 이 스크립트는 그렇게 하지 않고 결측을 있는 그대로 기록한다.
"""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

import psycopg


def find_gaps(dsn: str, date: str, raw_dir: str = "./data/raw") -> dict:
    conn = psycopg.connect(dsn)
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT DISTINCT batch_hour FROM raw.station_snapshots WHERE batch_dt = %s ORDER BY batch_hour",
                (date,),
            )
            observed_hours = [r[0] for r in cur.fetchall()]
    finally:
        conn.close()

    if not observed_hours:
        return {"date": date, "recoverable": [], "unrecoverable": []}

    lo, hi = min(observed_hours), max(observed_hours)
    missing = sorted(set(range(lo, hi + 1)) - set(observed_hours))

    recoverable, unrecoverable = [], []
    for hour in missing:
        raw_file = Path(raw_dir) / f"dt={date}" / f"hour={hour:02d}" / "stations.jsonl"
        if raw_file.exists():
            recoverable.append(hour)
        else:
            unrecoverable.append(hour)

    return {"date": date, "recoverable": recoverable, "unrecoverable": unrecoverable}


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
            print(f"[freshness_check] {args.date}: 결측 없음")

    sys.exit(1 if has_gap else 0)


if __name__ == "__main__":
    main()