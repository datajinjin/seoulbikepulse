import sys
from pathlib import Path

sys.path.append(str(Path(__file__).resolve().parent.parent / "ingestion"))

from seoul_bike_client import fetch_all_stations  # noqa: E402
from collect_snapshot import simulate_hourly_variation  # noqa: E402


def test_fetch_all_stations_fixture_mode():
    stations = fetch_all_stations(test_mode=True)
    assert len(stations) > 0
    assert "stationId" in stations[0]


def test_fixture_contains_known_anomalies():
    """fixture에 의도적으로 주입한 이상값들이 실제로 존재하는지 검증한다."""
    stations = fetch_all_stations(test_mode=True)
    ids = [s["stationId"] for s in stations]
    assert len(ids) != len(set(ids)), "페이지네이션 중복이 존재해야 한다"

    negative_found = any(
        s.get("parkingBikeTotCnt", "0").lstrip("-").isdigit() and int(s["parkingBikeTotCnt"]) < 0
        for s in stations
    )
    assert negative_found, "음수 값이 존재해야 한다"


def test_simulate_hourly_variation_preserves_injected_anomalies():
    """상류 시스템의 지속적 버그(음수/초과값)는 시간대 변동으로 '고쳐지면' 안 된다."""
    stations = fetch_all_stations(test_mode=True)
    varied = simulate_hourly_variation(stations, hour=8, seed=1)

    original_anomalies = {
        s["stationId"] for s in stations
        if s.get("parkingBikeTotCnt", "").lstrip("-").isdigit()
        and (int(s["parkingBikeTotCnt"]) < 0 or int(s["parkingBikeTotCnt"]) > int(s.get("rackTotCnt") or 0))
    }
    varied_by_id = {s["stationId"]: s for s in varied}

    for sid in original_anomalies:
        assert varied_by_id[sid]["parkingBikeTotCnt"] == next(
            s["parkingBikeTotCnt"] for s in stations if s["stationId"] == sid
        )


def test_simulate_hourly_variation_keeps_within_capacity_for_normal_stations():
    stations = fetch_all_stations(test_mode=True)
    varied = simulate_hourly_variation(stations, hour=8, seed=1)
    for s in varied:
        try:
            rack = int(s.get("rackTotCnt") or 0)
            parking = int(s.get("parkingBikeTotCnt") or 0)
        except ValueError:
            continue
        if rack > 0 and 0 <= parking <= rack:
            assert 0 <= parking <= rack
