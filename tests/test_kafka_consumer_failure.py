"""
Kafka Consumer의 crash/failure semantics를 실제로 재현해서 증명하는 통합 테스트.

이 테스트들은 실제 Postgres에 연결해서 동작한다 (순수 유닛 테스트로는
"트랜잭션 도중 죽는 시점"을 정밀하게 재현하기 어렵기 때문이다).

검증하는 시나리오:
    1. 정상 케이스: count가 threshold에 도달하면 state+alert가 함께 커밋된다.
    2. 크래시 시뮬레이션: alert insert 도중 예외가 발생하면, 이미 실행된
       state update도 함께 롤백되어 "state만 반영되고 alert는 없는"
       불일치 상태가 생기지 않는다.
    3. 재처리(replay): 크래시 이후 같은 메시지를 다시 처리해도, 트랜잭션이
       전부 롤백됐으므로 count가 정확히 이어져서 처리되고 중복 alert도 없다.
"""
from __future__ import annotations

import os
import sys
from pathlib import Path
from unittest.mock import patch

import psycopg
import pytest

sys.path.append(str(Path(__file__).resolve().parent.parent / "kafka"))
from consumer_stockout_detection import (
    get_state,
    update_state_and_maybe_alert,
)

TEST_DSN = os.environ.get(
    "TEST_DSN", "host=localhost dbname=seoulbikepulse user=postgres password=postgres"
)
TEST_STATION_ID = "TEST-KAFKA-FAILURE"


@pytest.fixture
def conn():
    """각 테스트 전후로 이 station_id의 상태를 깨끗하게 정리한다."""
    c = psycopg.connect(TEST_DSN)
    with c.cursor() as cur:
        cur.execute("DELETE FROM ops.stockout_state WHERE station_id = %s", (TEST_STATION_ID,))
        cur.execute("DELETE FROM ops.realtime_alerts WHERE station_id = %s", (TEST_STATION_ID,))
    c.commit()
    yield c
    with c.cursor() as cur:
        cur.execute("DELETE FROM ops.stockout_state WHERE station_id = %s", (TEST_STATION_ID,))
        cur.execute("DELETE FROM ops.realtime_alerts WHERE station_id = %s", (TEST_STATION_ID,))
    c.commit()
    c.close()


def test_normal_case_commits_state_and_alert_together(conn):
    """threshold에 도달하면 state와 alert가 하나의 트랜잭션으로 함께 커밋된다."""
    update_state_and_maybe_alert(
        conn, TEST_STATION_ID, count=3, streak_started_at="2026-09-25T10:00:00+00:00",
        threshold=3, detail="3회 연속 관측",
    )

    count, _streak = get_state(conn, TEST_STATION_ID)
    assert count == 3

    with conn.cursor() as cur:
        cur.execute(
            "SELECT count(*) FROM ops.realtime_alerts WHERE station_id = %s", (TEST_STATION_ID,)
        )
        alert_count = cur.fetchone()[0]
    assert alert_count == 1


def test_crash_during_alert_insert_rolls_back_state_too(conn):
    """alert insert 도중 예외가 발생하면(=consumer crash 시뮬레이션),
    이미 실행된 state update도 함께 롤백되어야 한다.

    이게 이 테스트의 핵심이다 — 트랜잭션을 하나로 묶은 이유가 바로 이 상황을
    막기 위해서였다. 만약 롤백이 안 되면, state=3이 남았는데 alert는 없는
    상태가 영구히 남아 count==threshold(또는 >=)를 다시 만족 못 시킬 수 있다.
    """
    # _insert_alert_no_commit이 예외를 던지도록 강제해 "insert 도중 crash"를 재현한다.
    with (
        patch(
            "consumer_stockout_detection._insert_alert_no_commit",
            side_effect=psycopg.errors.OperationalError("simulated crash during alert insert"),
        ),
        pytest.raises(psycopg.errors.OperationalError),
    ):
        update_state_and_maybe_alert(
                conn, TEST_STATION_ID, count=3, streak_started_at="2026-09-25T10:00:00+00:00",
                threshold=3, detail="3회 연속 관측",
            )

    # 트랜잭션이 롤백됐으므로, state가 반영되지 않은 것(0, None)이어야 한다 —
    # "state만 있고 alert는 없는" 불일치가 생기지 않았다는 증거.
    count, streak = get_state(conn, TEST_STATION_ID)
    assert count == 0
    assert streak is None

    with conn.cursor() as cur:
        cur.execute(
            "SELECT count(*) FROM ops.realtime_alerts WHERE station_id = %s", (TEST_STATION_ID,)
        )
        alert_count = cur.fetchone()[0]
    assert alert_count == 0


def test_replay_after_crash_recovers_correctly(conn):
    """크래시로 롤백된 이후, 같은 메시지를 다시 처리(replay)하면 정상적으로
    count가 이어지고 alert가 정확히 1건만 생겨야 한다 (중복 없음)."""
    # 1차: crash로 실패 (위 테스트와 동일한 상황)
    with (
        patch(
            "consumer_stockout_detection._insert_alert_no_commit",
            side_effect=psycopg.errors.OperationalError("simulated crash"),
        ),
        pytest.raises(psycopg.errors.OperationalError),
    ):
        update_state_and_maybe_alert(
                conn, TEST_STATION_ID, count=3, streak_started_at="2026-09-25T10:00:00+00:00",
                threshold=3, detail="3회 연속 관측",
            )

    # 롤백 확인 (이전 테스트와 동일)
    count, _ = get_state(conn, TEST_STATION_ID)
    assert count == 0

    # 2차: Kafka가 offset을 커밋 안 했으므로 같은 메시지를 재전달했다고 가정하고,
    # 정확히 동일한 인자로 다시 호출한다 (재처리/replay).
    update_state_and_maybe_alert(
        conn, TEST_STATION_ID, count=3, streak_started_at="2026-09-25T10:00:00+00:00",
        threshold=3, detail="3회 연속 관측",
    )

    count, _streak = get_state(conn, TEST_STATION_ID)
    assert count == 3

    with conn.cursor() as cur:
        cur.execute(
            "SELECT count(*) FROM ops.realtime_alerts WHERE station_id = %s", (TEST_STATION_ID,)
        )
        alert_count = cur.fetchone()[0]
    # 정확히 1건만 있어야 한다 — 재처리해도 중복 alert가 없어야 한다.
    assert alert_count == 1


def test_duplicate_streak_does_not_create_duplicate_alert(conn):
    """같은 streak_started_at으로 여러 번 alert를 시도해도(예: count가 threshold를
    넘어 계속 호출되는 상황), UNIQUE 제약이 실제로 중복을 막아야 한다."""
    for count in (3, 4, 5):
        detail = f"{count}회 연속 관측"
        update_state_and_maybe_alert(
            conn, TEST_STATION_ID, count=count, streak_started_at="2026-09-25T10:00:00+00:00",
            threshold=3, detail=detail,
        )

    with conn.cursor() as cur:
        cur.execute(
            "SELECT count(*) FROM ops.realtime_alerts WHERE station_id = %s", (TEST_STATION_ID,)
        )
        alert_count = cur.fetchone()[0]
    assert alert_count == 1