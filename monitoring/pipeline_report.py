"""파이프라인 헬스체크 리포트."""
from __future__ import annotations

import argparse

import psycopg


def print_table(cur, title: str):
    rows = cur.fetchall()
    cols = [d[0] for d in cur.description]
    print(f"\n=== {title} ===")
    print(" | ".join(cols))
    for r in rows:
        print(" | ".join(str(v) for v in r))
    if not rows:
        print("(no rows)")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--dsn", default="host=localhost dbname=seoulbikepulse user=postgres password=postgres")
    args = parser.parse_args()

    conn = psycopg.connect(args.dsn)
    with conn.cursor() as cur:
        cur.execute(
            """SELECT dag_id, execution_date, execution_hour, status, rows_processed
               FROM ops.pipeline_runs ORDER BY run_id DESC LIMIT 10"""
        )
        print_table(cur, "최근 파이프라인 실행 이력")

        cur.execute(
            """SELECT batch_dt, batch_hour, count(*) as core_cnt,
                      round(avg(utilization_pct),1) as avg_utilization
               FROM core.core_snapshots GROUP BY batch_dt, batch_hour
               ORDER BY batch_dt DESC, batch_hour DESC LIMIT 10"""
        )
        print_table(cur, "시간대별 평균 거치율")

        cur.execute(
            """SELECT failure_reason, count(*) FROM quarantine.quarantine_snapshots
               GROUP BY failure_reason ORDER BY 2 DESC"""
        )
        print_table(cur, "Data Quality 실패 사유별 건수")

        cur.execute(
            """SELECT station_id, count(*) as out_of_bikes_hours
               FROM core.core_snapshots WHERE parking_bike_cnt = 0
               GROUP BY station_id ORDER BY 2 DESC LIMIT 10"""
        )
        print_table(cur, "재고 고갈(자전거 0대) 최다 대여소 Top 10")

    conn.close()


if __name__ == "__main__":
    main()
