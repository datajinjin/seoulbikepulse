"""raw/staging/core/quarantine 건수 대사 검증 (파티션: batch_dt + batch_hour)."""
from __future__ import annotations

import argparse
import sys

import psycopg


def run(dsn: str, date: str, hour: int) -> bool:
    conn = psycopg.connect(dsn)
    ok = True
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT count(*) FROM raw.station_snapshots WHERE batch_dt=%s AND batch_hour=%s", (date, hour)
            )
            raw_cnt = cur.fetchone()[0]

            cur.execute(
                "SELECT count(*) FROM staging.stg_snapshots WHERE batch_dt=%s AND batch_hour=%s", (date, hour)
            )
            staging_cnt = cur.fetchone()[0]

            cur.execute(
                "SELECT count(*) FROM core.core_snapshots WHERE batch_dt=%s AND batch_hour=%s", (date, hour)
            )
            core_cnt = cur.fetchone()[0]

            cur.execute(
                "SELECT count(*) FROM quarantine.quarantine_snapshots WHERE batch_dt=%s AND batch_hour=%s",
                (date, hour),
            )
            quarantine_cnt = cur.fetchone()[0]

            print(f"[reconciliation] date={date} hour={hour}")
            print(f"  raw={raw_cnt} staging(dedup)={staging_cnt} core={core_cnt} quarantine={quarantine_cnt}")

            if staging_cnt != core_cnt + quarantine_cnt:
                print("  [FAIL] staging != core + quarantine", file=sys.stderr)
                ok = False
            else:
                print("  [PASS] staging = core + quarantine")
    finally:
        conn.close()
    return ok


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--dsn", default="host=localhost dbname=seoulbikepulse user=postgres password=postgres")
    parser.add_argument("--date", required=True)
    parser.add_argument("--hour", type=int, required=True)
    args = parser.parse_args()

    if not run(args.dsn, args.date, args.hour):
        sys.exit(1)


if __name__ == "__main__":
    main()
