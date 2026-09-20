"""
Raw Layer 적재기. 같은 시간대(batch_dt + batch_hour)를 여러 번 적재해도 결과가 동일하도록,
파티션 delete-then-insert 전략(기존 파티션 삭제 후 재삽입)을 시간 단위로 적용한다.
이건 append-only가 아니라 idempotent overwrite다 — docker/init.sql의 raw.station_snapshots
주석 참고.
"""
from __future__ import annotations

import argparse
import json
from datetime import datetime, timezone
from pathlib import Path

import psycopg


def load_snapshot(dsn: str, jsonl_path: Path, date: str, hour: int, dag_id: str = "seoulbikepulse_batch") -> int:
    with jsonl_path.open("r", encoding="utf-8") as f:
        rows = [json.loads(line) for line in f]

    conn = psycopg.connect(dsn)
    started = datetime.now(timezone.utc)
    try:
        with conn.cursor() as cur:
            cur.execute(
                "DELETE FROM raw.station_snapshots WHERE batch_dt = %s AND batch_hour = %s",
                (date, hour),
            )
            records = [
                (
                    r.get("stationId"), r.get("stationName"),
                    r.get("stationLatitude"), r.get("stationLongitude"),
                    r.get("rackTotCnt"), r.get("parkingBikeTotCnt"), r.get("shared"),
                    r.get("polled_at"), r.get("observed_at"), date, hour,
                )
                for r in rows
            ]
            # psycopg(v3)에는 execute_values가 없어서 executemany로 대체한다.
            # 이 프로젝트 규모(대여소 수백 개/시간)에서는 성능 차이가 무시할 만한 수준이다.
            cur.executemany(
                """INSERT INTO raw.station_snapshots
                   (station_id, station_name, station_latitude, station_longitude,
                    rack_total_cnt, parking_bike_cnt, shared_ratio, polled_at, observed_at, batch_dt, batch_hour)
                   VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)""",
                records,
            )
        conn.commit()

        with conn.cursor() as cur:
            cur.execute(
                """INSERT INTO ops.pipeline_runs
                   (dag_id, execution_date, execution_hour, task, status, rows_processed, started_at, finished_at, detail)
                   VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s)""",
                (dag_id, date, hour, "load_raw", "SUCCESS", len(records),
                 started, datetime.now(timezone.utc), str(jsonl_path)),
            )
        conn.commit()
        return len(records)
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--dsn", default="host=localhost dbname=seoulbikepulse user=postgres password=postgres")
    parser.add_argument("--date", required=True)
    parser.add_argument("--hour", type=int, required=True)
    parser.add_argument("--raw-dir", default="./data/raw")
    # 이전 버전은 이 값이 항상 "seoulbikepulse_batch"로 하드코딩되어 있어,
    # auto_recover.py가 이 스크립트를 재사용해도 pipeline_runs에는 실제 호출 주체가
    # 아닌 batch DAG로 기록됐다. --dag-id로 실제 호출 주체를 명시할 수 있게 했다.
    parser.add_argument("--dag-id", default="seoulbikepulse_batch")
    args = parser.parse_args()

    path = Path(args.raw_dir) / f"dt={args.date}" / f"hour={args.hour:02d}" / "stations.jsonl"
    n = load_snapshot(args.dsn, path, args.date, args.hour, dag_id=args.dag_id)
    print(f"[load_raw] date={args.date} hour={args.hour} rows={n}")


if __name__ == "__main__":
    main()