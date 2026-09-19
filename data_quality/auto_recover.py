"""
자동 복구 오케스트레이터 (재설계 버전).

원칙: 이 스크립트는 절대로 API를 다시 호출해서 과거 시각의 값을 '지어내지' 않는다.
    - recoverable (raw 원본 파일 존재): 그 원본을 그대로 Postgres에 재적재(replay)한다.
      collect_snapshot.py는 호출하지 않는다 -- 새 데이터를 만드는 게 아니라
      이미 있는 원본을 재생하는 것이기 때문이다.
    - unrecoverable (raw 원본 자체가 없음): ops.data_gaps 테이블에 '영구 결측'으로
      명시적으로 기록하고 넘어간다. 이 시간대는 어떤 방법으로도 진짜 값을 복구할 수 없다.
"""
from __future__ import annotations

import argparse
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path

import psycopg
from freshness_check import find_gaps

BASE = Path(__file__).resolve().parent.parent


def run(cmd: list[str]) -> None:
    print(f"  $ {' '.join(cmd)}")
    result = subprocess.run(cmd, cwd=BASE, capture_output=True, text=True, check=False)
    if result.returncode != 0:
        print(result.stdout[-2000:])
        print(result.stderr[-2000:], file=sys.stderr)
        raise RuntimeError(f"command failed: {' '.join(cmd)}")


def record_permanent_gap(dsn: str, date: str, hour: int) -> None:
    conn = psycopg.connect(dsn)
    with conn.cursor() as cur:
        cur.execute(
            """INSERT INTO ops.data_gaps (batch_dt, batch_hour, reason, detected_at)
               VALUES (%s, %s, %s, %s)
               ON CONFLICT (batch_dt, batch_hour) DO NOTHING""",
            (date, hour, "raw_snapshot_never_captured", datetime.now(timezone.utc)),
        )
    conn.commit()
    conn.close()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--dsn", default="host=localhost dbname=seoulbikepulse user=postgres password=postgres")
    parser.add_argument("--date", required=True)
    parser.add_argument("--raw-dir", default="./data/raw")
    args = parser.parse_args()

    gaps = find_gaps(args.dsn, args.date, args.raw_dir)

    if not gaps["recoverable"] and not gaps["unrecoverable"]:
        print(f"[auto_recover] {args.date}: 결측 없음, 복구 불필요")
        return

    for hour in gaps["recoverable"]:
        print(f"[auto_recover] {args.date} {hour:02d}시: raw 원본 재생(replay) 시작")
        run(["python3", "ingestion/load_raw.py", "--date", args.date, "--hour", str(hour), "--dsn", args.dsn])
        print(f"[auto_recover] {args.date} {hour:02d}시: 재적재 완료")

    for hour in gaps["unrecoverable"]:
        print(f"[auto_recover] {args.date} {hour:02d}시: raw 원본 없음 -> 영구 결측으로 기록 (값을 지어내지 않음)")
        record_permanent_gap(args.dsn, args.date, hour)

    if gaps["recoverable"]:
        run(["dbt", "run", "--select", "staging", "core", "mart", "--project-dir", "dbt/seoulbikepulse"])
        run(["dbt", "test", "--project-dir", "dbt/seoulbikepulse"])

    remaining = find_gaps(args.dsn, args.date, args.raw_dir)
    if remaining["recoverable"]:
        print(f"[auto_recover] 경고: 재생 후에도 남은 결측 -> {remaining['recoverable']}", file=sys.stderr)
        sys.exit(1)

    print(
        f"[auto_recover] {args.date}: recoverable {len(gaps['recoverable'])}건 재생 완료, "
        f"unrecoverable {len(gaps['unrecoverable'])}건 영구 결측으로 기록됨"
    )


if __name__ == "__main__":
    main()