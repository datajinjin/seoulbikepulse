"""raw.station_master 적재기. 마스터 데이터는 자주 바뀌지 않으므로 전체를 매번 upsert한다."""
from __future__ import annotations

import argparse
import json
from pathlib import Path

import psycopg


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--dsn", default="host=localhost dbname=seoulbikepulse user=postgres password=postgres")
    parser.add_argument("--path", default="./ingestion/fixtures/station_master.jsonl")
    args = parser.parse_args()

    with Path(args.path).open("r", encoding="utf-8") as f:
        rows = [json.loads(line) for line in f]

    conn = psycopg.connect(args.dsn)
    with conn.cursor() as cur:
        records = [
            (r["station_id"], r["district"], r["capacity"], r["opened_at"], r["closed_at"], r["effective_date"])
            for r in rows
        ]
        cur.executemany(
            """INSERT INTO raw.station_master (station_id, district, capacity, opened_at, closed_at, effective_date)
               VALUES (%s,%s,%s,%s,%s,%s)
               ON CONFLICT (station_id, effective_date) DO UPDATE
               SET district = EXCLUDED.district, capacity = EXCLUDED.capacity,
                   opened_at = EXCLUDED.opened_at, closed_at = EXCLUDED.closed_at""",
            records,
        )
    conn.commit()
    conn.close()
    print(f"[load_station_master] {len(records)} rows loaded")


if __name__ == "__main__":
    main()
