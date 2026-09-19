"""
파이프라인 실행 지표를 ops.pipeline_metrics에 기록하는 공용 모듈.

두 가지 모드로 쓰인다:
    - 시간 단위 (--hour 지정): seoulbikepulse_batch DAG에서 사용
    - 일 단위 집계 (--hour 생략): seoulbikepulse_freshness_monitor DAG에서 사용

주의: processing_latency_sec는 파이프라인 전체(collect~reconciliation) 소요 시간이
아니라, 이 스크립트 자신이 지표를 계산하는 데 걸린 시간(수 초 이내)만 측정한다.
전체 파이프라인 소요 시간은 --pipeline-duration-sec 인자로 DAG가 명시적으로 전달해야 한다.
status도 이 스크립트가 자체 판단하는 게 아니라, DAG가 앞선 태스크들의 실제 성공/실패
여부를 --status로 명시적으로 전달해야 정확하게 기록된다 (기본값에 의존하면 항상
success로 찍히는 문제가 있었다).
"""
from __future__ import annotations

import argparse
from datetime import datetime, timezone

import psycopg


def compute_and_record(
    dsn: str,
    dag_id: str,
    batch_dt: str,
    batch_hour: int | None,
    status: str,
    recovery_attempted: bool,
    pipeline_duration_sec: float | None,
) -> None:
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

        total = rows_ingested + rows_quarantined
        quarantine_rate = round(rows_quarantined / total, 4) if total > 0 else 0.0
        # freshness_status는 "지금 시점에 결측이 남아있는가"를 보여준다.
        # 복구에 성공했으면 fresh로 바뀌는 게 맞다 — 그래서 recovery_attempted를
        # 별도 인자로 받아, "복구가 성공해서 결측이 사라졌다"는 이력이
        # freshness_status에 가려지지 않도록 한다.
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
                    quarantine_rate, freshness_status, pipeline_duration_sec,
                    recovery_attempted, status, datetime.now(timezone.utc),
                ),
            )
        conn.commit()
    finally:
        conn.close()

    scope = f"hour={batch_hour}" if batch_hour is not None else "전체(daily)"
    print(
        f"[metrics_recorder] {dag_id} {batch_dt} {scope}: "
        f"ingested={rows_ingested} quarantined={rows_quarantined} "
        f"(rate={quarantine_rate}) freshness={freshness_status} "
        f"pipeline_duration={pipeline_duration_sec}s status={status} recovery_attempted={recovery_attempted}"
    )


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--dsn", default="host=localhost dbname=seoulbikepulse user=postgres password=postgres")
    parser.add_argument("--dag-id", required=True)
    parser.add_argument("--date", required=True)
    parser.add_argument("--hour", type=int, default=None)
    # --status는 이제 default를 두지 않는다: DAG가 앞선 태스크들의 실제 상태를
    # 명시적으로 판단해서 넘겨야 한다. 이걸 강제해야 "항상 success로 찍히는" 문제가
    # 재발하지 않는다.
    parser.add_argument("--status", required=True, choices=["success", "failed"])
    parser.add_argument("--recovery-attempted", action="store_true")
    parser.add_argument(
        "--pipeline-duration-sec", type=float, default=None,
        help="파이프라인 전체(collect~reconciliation) 소요 시간(초). DAG가 계산해서 전달해야 한다.",
    )
    args = parser.parse_args()

    compute_and_record(
        args.dsn, args.dag_id, args.date, args.hour,
        status=args.status,
        recovery_attempted=args.recovery_attempted,
        pipeline_duration_sec=args.pipeline_duration_sec,
    )


if __name__ == "__main__":
    main()