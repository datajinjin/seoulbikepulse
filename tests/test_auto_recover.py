"""
auto_recover.py가 partial snapshot을 실제로 인지하고 ops.data_gaps에
기록하는지 검증하는 회귀 테스트.

리뷰 지적: 초기 버전은 gaps["partial"]을 전혀 조회하지 않아, recoverable/
unrecoverable이 둘 다 비어있으면 partial이 있어도 "결측 없음"으로 잘못
판정하고 조용히 종료했다. completeness 검증(freshness_check.py)을 추가하면서
그걸 소비하는 auto_recover.py를 함께 고치지 않은 실수였다.
"""
from __future__ import annotations

import os
import sys
from pathlib import Path
from unittest.mock import patch

import psycopg
import pytest

sys.path.append(str(Path(__file__).resolve().parent.parent / "data_quality"))
from auto_recover import main as auto_recover_main  # noqa: E402

TEST_DSN = os.environ.get(
    "TEST_DSN", "host=localhost dbname=seoulbikepulse user=postgres password=postgres"
)
TEST_DATE = "2099-06-15"  # 실제 데이터와 절대 겹치지 않을 미래 날짜


@pytest.fixture
def conn():
    c = psycopg.connect(TEST_DSN)
    with c.cursor() as cur:
        cur.execute("DELETE FROM ops.data_gaps WHERE batch_dt = %s", (TEST_DATE,))
    c.commit()
    yield c
    with c.cursor() as cur:
        cur.execute("DELETE FROM ops.data_gaps WHERE batch_dt = %s", (TEST_DATE,))
    c.commit()
    c.close()


def test_partial_snapshot_is_recorded_to_data_gaps(conn, monkeypatch):
    """find_gaps가 partial 결과를 반환하면, auto_recover.py가 이걸 무시하지 않고
    ops.data_gaps에 reason='partial_snapshot'으로 명시적으로 기록해야 한다."""
    fake_gaps = {
        "date": TEST_DATE,
        "expected_hours": [8],
        "recoverable": [],
        "unrecoverable": [],
        "partial": [
            {"hour": 8, "actual_count": 50, "list_total_count": 301, "ratio": 0.166}
        ],
    }

    call_count = {"n": 0}

    def fake_find_gaps(*args, **kwargs):
        call_count["n"] += 1
        # 두 번째 호출(재검증)은 이미 처리됐다고 가정하고 빈 결과를 준다 —
        # 실제 auto_recover.py가 마지막에 remaining을 재조회하기 때문이다.
        if call_count["n"] == 1:
            return fake_gaps
        return {**fake_gaps, "recoverable": [], "unrecoverable": [], "partial": []}

    monkeypatch.setattr("auto_recover.find_gaps", fake_find_gaps)
    monkeypatch.setattr(
        "sys.argv",
        ["auto_recover.py", "--date", TEST_DATE, "--dsn", TEST_DSN],
    )

    auto_recover_main()

    with conn.cursor() as cur:
        cur.execute(
            "SELECT reason FROM ops.data_gaps WHERE batch_dt = %s AND batch_hour = 8",
            (TEST_DATE,),
        )
        row = cur.fetchone()

    assert row is not None, "partial snapshot이 ops.data_gaps에 기록되지 않았습니다"
    assert row[0] == "partial_snapshot"


def test_no_gaps_at_all_does_not_touch_data_gaps(conn, monkeypatch):
    """recoverable/unrecoverable/partial이 전부 비어있으면, 정상적으로
    아무것도 기록하지 않고 조용히 종료해야 한다 (회귀 확인)."""
    empty_gaps = {
        "date": TEST_DATE, "expected_hours": [8],
        "recoverable": [], "unrecoverable": [], "partial": [],
    }

    monkeypatch.setattr("auto_recover.find_gaps", lambda *a, **k: empty_gaps)
    monkeypatch.setattr(
        "sys.argv",
        ["auto_recover.py", "--date", TEST_DATE, "--dsn", TEST_DSN],
    )

    auto_recover_main()

    with conn.cursor() as cur:
        cur.execute("SELECT count(*) FROM ops.data_gaps WHERE batch_dt = %s", (TEST_DATE,))
        count = cur.fetchone()[0]

    assert count == 0