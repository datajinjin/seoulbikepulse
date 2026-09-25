"""
freshness_check.py의 completeness(partial snapshot) 검증 회귀 테스트.
"""
from __future__ import annotations

import os
import sys
from pathlib import Path

import psycopg
import pytest

sys.path.append(str(Path(__file__).resolve().parent.parent / "data_quality"))
from freshness_check import check_completeness  # noqa: E402

TEST_DSN = os.environ.get(
    "TEST_DSN", "host=localhost dbname=seoulbikepulse user=postgres password=postgres"
)
TEST_DATE = "2099-01-01"  # 실제 데이터와 절대 겹치지 않을 미래 날짜
TEST_HOUR = 0


@pytest.fixture
def conn():
    c = psycopg.connect(TEST_DSN)
    with c.cursor() as cur:
        cur.execute(
            "DELETE FROM raw.station_snapshots WHERE batch_dt = %s AND batch_hour = %s",
            (TEST_DATE, TEST_HOUR),
        )
    c.commit()
    yield c
    with c.cursor() as cur:
        cur.execute(
            "DELETE FROM raw.station_snapshots WHERE batch_dt = %s AND batch_hour = %s",
            (TEST_DATE, TEST_HOUR),
        )
    c.commit()
    c.close()


def _insert_snapshot_rows(conn, count: int, list_total_count: int) -> None:
    with conn.cursor() as cur:
        for i in range(count):
            cur.execute(
                """INSERT INTO raw.station_snapshots
                   (station_id, station_name, station_latitude, station_longitude,
                    rack_total_cnt, parking_bike_cnt, shared_ratio, list_total_count, batch_dt, batch_hour)
                   VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)""",
                (f"ST-{i}", f"station {i}", "37.5", "127.0", "10", "5", "50.0",
                 list_total_count, TEST_DATE, TEST_HOUR),
            )
    conn.commit()


def test_full_snapshot_is_not_flagged_as_partial(conn):
    """실제 건수가 list_total_count와 정확히 일치하면 partial이 아니다."""
    _insert_snapshot_rows(conn, count=301, list_total_count=301)
    result = check_completeness(conn, TEST_DATE, TEST_HOUR)
    assert result is None


def test_severely_incomplete_snapshot_is_flagged_as_partial(conn):
    """301건이 와야 하는데 50건만 오면(비율 16.6%), partial로 잡혀야 한다."""
    _insert_snapshot_rows(conn, count=50, list_total_count=301)
    result = check_completeness(conn, TEST_DATE, TEST_HOUR)
    assert result is not None
    assert result["actual_count"] == 50
    assert result["list_total_count"] == 301
    assert result["ratio"] < 0.9


def test_slightly_incomplete_snapshot_within_threshold_is_not_flagged(conn):
    """95%가 왔으면(임계치 90% 이상), partial로 잡히지 않아야 한다."""
    _insert_snapshot_rows(conn, count=286, list_total_count=301)  # 95.0%
    result = check_completeness(conn, TEST_DATE, TEST_HOUR)
    assert result is None


def test_missing_list_total_count_skips_completeness_check(conn):
    """list_total_count 정보 자체가 없으면(구버전 데이터 등), 정보 부족을
    '불완전하다'고 오판하지 않고 건너뛰어야 한다."""
    _insert_snapshot_rows(conn, count=10, list_total_count=0)
    result = check_completeness(conn, TEST_DATE, TEST_HOUR)
    assert result is None