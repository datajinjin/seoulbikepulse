"""
파이프라인 실행 지표를 ops.pipeline_metrics에 기록하는 공용 모듈.

두 가지 모드로 쓰인다:
    - 시간 단위 (--hour 지정): seoulbikepulse_batch DAG에서 사용
    - 일 단위 집계 (--hour 생략): seoulbikepulse_freshness_monitor DAG에서 사용
"""
from __future__ import annotations

import argparse
import time
from datetime import datetime, timezone

import psycopg


def compute_and_record(
    dsn: str,
    dag_id: str,
    batch_dt: str,
    batch_hour: int | None,
    status: str = "success",
    recovery_attempted: bool = False,
) -> None:
    start = time.time()
    conn = psycopg.connect(dsn)
    try:
        with conn.cursor() as cur:
            if batch_hour is not None:
                cur.execute(
                    "SELECT count(*) FROM core.core_snapshots WHERE batch_dt = %s AND batch_hour = %s",
                    (batch_dt, batch_hour),
                )
                rows_ingested = cur.fetchone()[0]
                cur.execute(
                    "SELECT count(*) FROM quarantine.quarantine_snapshots WHERE batch_dt = %s AND batch_hour = %s",
                    (batch_dt, batch_hour),
                )
                rows_quarantined = cur.fetchone()[0]
                cur.execute(
                    "SELECT count(*) FROM ops.data_gaps WHERE batch_dt = %s AND batch_hour = %s",
                    (batch_dt, batch_hour),
                )
                is_gap = cur.fetchone()[0] > 0
            else:
                # 일 단위 집계: 그날 전체 시간대를 합산한다.
                cur.execute(
                    "SELECT count(*) FROM core.core_snapshots WHERE batch_dt = %s",
                    (batch_dt,),
                )
                rows_ingested = cur.fetchone()[0]
                cur.execute(
                    "SELECT count(*) FROM quarantine.quarantine_snapshots WHERE batch_dt = %s",
                    (batch_dt,),
                )
                rows_quarantined = cur.fetchone()[0]
                cur.execute(
                    "SELECT count(*) FROM ops.data_gaps WHERE batch_dt = %s",
                    (batch_dt,),
                )
                is_gap = cur.fetchone()[0] > 0

        latency = round(time.time() - start, 2)
        total = rows_ingested + rows_quarantined
        quarantine_rate = round(rows_quarantined / total, 4) if total > 0 else 0.0
        freshness_status = "unrecoverable_gap" if is_gap else "fresh"

        with conn.cursor() as cur:
            cur.execute(
                """INSERT INTO ops.pipeline_metrics
                   (dag_id, batch_dt, batch_hour, rows_ingested, rows_quarantined,
                    quarantine_rate, freshness_status, processing_latency_sec,
                    recovery_attempted, status, recorded_at)
                   VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)""",
                (
                    dag_id, batch_dt, batch_hour, rows_ingested, rows_quarantined,
                    quarantine_rate, freshness_status, latency,
                    recovery_attempted or is_gap, status, datetime.now(timezone.utc),
                ),
            )
        conn.commit()
    finally:
        conn.close()

    scope = f"hour={batch_hour}" if batch_hour is not None else "전체(daily)"
    print(
        f"[metrics_recorder] {dag_id} {batch_dt} {scope}: "
        f"ingested={rows_ingested} quarantined={rows_quarantined} "
        f"(rate={quarantine_rate}) freshness={freshness_status} status={status}"
    )


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--dsn", default="host=localhost dbname=seoulbikepulse user=postgres password=postgres")
    parser.add_argument("--dag-id", required=True)
    parser.add_argument("--date", required=True)
    parser.add_argument("--hour", type=int, default=None)
    parser.add_argument("--status", default="success", choices=["success", "failed"])
    parser.add_argument("--recovery-attempted", action="store_true")
    args = parser.parse_args()

    compute_and_record(
        args.dsn, args.dag_id, args.date, args.hour,
        status=args.status, recovery_attempted=args.recovery_attempted,
    )


if __name__ == "__main__":
    main()