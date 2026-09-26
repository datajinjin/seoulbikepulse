"""
Data Contract 검증 테스트.

CI(GitHub Actions)에서 매번 실행되어, 서울시 API의 정상/비정상 payload를
fixture로 만들어 ingestion/data_contract.py가 의도대로 판정하는지 확인한다.
"""
import sys
from pathlib import Path

import pytest

sys.path.append(str(Path(__file__).resolve().parent.parent / "ingestion"))

from data_contract import (
    ContractResult,
    ContractViolation,
    validate_batch,
    validate_station,
)

VALID_PAYLOAD = {
    "stationId": "ST-1",
    "stationName": "테스트 대여소",
    "stationLatitude": 37.5665,
    "stationLongitude": 126.9780,
    "rackTotCnt": "10",
    "parkingBikeTotCnt": "5",
    "shared": "50.0",
}


def test_valid_payload_passes():
    """정상 payload는 VALID로 통과해야 한다."""
    result, model, new_fields = validate_station(VALID_PAYLOAD)
    assert result == ContractResult.VALID
    assert model is not None
    assert new_fields == []


def test_missing_required_field_is_rejected():
    """필수 필드(stationId)가 아예 없으면 MISSING_FIELD로 차단해야 한다."""
    payload = dict(VALID_PAYLOAD)
    del payload["stationId"]

    with pytest.raises(ContractViolation) as exc_info:
        validate_station(payload)

    assert exc_info.value.violation_type == "MISSING_FIELD"
    assert exc_info.value.field_name == "stationId"


def test_type_mismatch_is_rejected():
    """rackTotCnt는 문자열이어야 하는데 숫자가 오면 TYPE_MISMATCH로 차단해야 한다."""
    payload = dict(VALID_PAYLOAD)
    payload["rackTotCnt"] = 10  # 문자열이 아니라 정수

    with pytest.raises(ContractViolation) as exc_info:
        validate_station(payload)

    assert exc_info.value.violation_type == "TYPE_MISMATCH"
    assert exc_info.value.field_name == "rackTotCnt"


def test_unexpected_new_field_is_additive_change_and_passes():
    """계약에 없는 새 필드가 추가되어도, 필수 필드가 다 있으면 통과시키되
    ADDITIVE_CHANGE로 분류해 관측 가능하게 해야 한다 (전체 차단은 과도함)."""
    payload = dict(VALID_PAYLOAD)
    payload["bikeType"] = "electric"  # 계약에 없는 새 필드

    result, model, new_fields = validate_station(payload)

    assert result == ContractResult.ADDITIVE_CHANGE
    assert model is not None  # 통과는 시킴
    assert "bikeType" in new_fields


def test_null_value_is_rejected_distinctly_from_missing():
    """필드가 존재하되 값이 null이면, missing과는 다른 NULL_VALUE로 구분해야 한다."""
    payload = dict(VALID_PAYLOAD)
    payload["stationId"] = None

    with pytest.raises(ContractViolation) as exc_info:
        validate_station(payload)

    assert exc_info.value.violation_type == "NULL_VALUE"
    assert exc_info.value.field_name == "stationId"


def test_validate_batch_isolates_violations_per_record():
    """배치 안에 위반 레코드가 섞여 있어도, 정상 레코드는 영향받지 않고
    개별적으로 분리되어야 한다 (레코드 단위 격리)."""
    good = dict(VALID_PAYLOAD)
    bad = dict(VALID_PAYLOAD)
    bad["stationId"] = None
    bad["stationName"] = "bad-station"

    result = validate_batch([good, bad])

    assert result["total"] == 2
    assert result["valid_count"] == 1
    assert result["violation_count"] == 1
    assert result["violations"][0]["violation_type"] == "NULL_VALUE"

def test_decimal_string_rejected_for_integer_field():
    """rackTotCnt는 dbt에서 ::int로 캐스팅되므로, "10.5" 같은 소수 문자열은
    float()로는 파싱되지만 정수가 아니므로 차단해야 한다."""
    payload = dict(VALID_PAYLOAD)
    payload["rackTotCnt"] = "10.5"

    with pytest.raises(ContractViolation) as exc_info:
        validate_station(payload)

    assert exc_info.value.violation_type == "NON_NUMERIC_STRING"
    assert exc_info.value.field_name == "rackTotCnt"


def test_nan_rejected_even_though_float_parses_it():
    """float("nan")은 파이썬에서 정상 파싱되지만, Postgres numeric/int
    캐스팅은 nan을 거부하므로 Contract 단계에서 차단해야 한다."""
    payload = dict(VALID_PAYLOAD)
    payload["rackTotCnt"] = "nan"

    with pytest.raises(ContractViolation) as exc_info:
        validate_station(payload)

    assert exc_info.value.violation_type == "NON_NUMERIC_STRING"


def test_inf_rejected_even_though_float_parses_it():
    """float("inf")도 nan과 동일한 이유로 차단해야 한다."""
    payload = dict(VALID_PAYLOAD)
    payload["rackTotCnt"] = "inf"

    with pytest.raises(ContractViolation) as exc_info:
        validate_station(payload)

    assert exc_info.value.violation_type == "NON_NUMERIC_STRING"


def test_decimal_string_allowed_for_shared_field():
    """shared는 dbt에서 ::numeric으로 캐스팅되므로, rackTotCnt와 달리
    소수 문자열이 정상적으로 통과해야 한다."""
    payload = dict(VALID_PAYLOAD)
    payload["shared"] = "10.5"

    result, _model, _new_fields = validate_station(payload)
    assert result == ContractResult.VALID


def test_nan_coordinate_is_rejected():
    """좌표가 nan이면 float | str 유니온을 통과하더라도, ::numeric 캐스팅이
    깨지므로 Contract 단계에서 차단해야 한다."""
    payload = dict(VALID_PAYLOAD)
    payload["stationLatitude"] = "nan"

    with pytest.raises(ContractViolation) as exc_info:
        validate_station(payload)

    assert exc_info.value.violation_type == "NON_NUMERIC_STRING"

def test_latitude_out_of_realistic_range_is_rejected():
    """위도가 999999처럼 숫자로는 파싱되지만 현실적으로 불가능한 값이면 차단해야 한다.
    이게 없으면 '숫자로 파싱 가능하다'는 이유만으로 core까지 흘러가는
    silent bad data가 될 수 있었다."""
    payload = dict(VALID_PAYLOAD)
    payload["stationLatitude"] = 999999.0

    with pytest.raises(ContractViolation) as exc_info:
        validate_station(payload)

    assert exc_info.value.violation_type == "NON_NUMERIC_STRING"
    assert exc_info.value.field_name == "stationLatitude"


def test_longitude_out_of_realistic_range_is_rejected():
    payload = dict(VALID_PAYLOAD)
    payload["stationLongitude"] = -999999.0

    with pytest.raises(ContractViolation) as exc_info:
        validate_station(payload)

    assert exc_info.value.violation_type == "NON_NUMERIC_STRING"


def test_zero_coordinate_still_allowed_as_unassigned_marker():
    """좌표 "0"은 신규 개설 대여소의 미배정 표현으로 알려진 정상 케이스이므로,
    범위 검증에서 예외로 계속 허용되어야 한다 (quarantine의 missing_coordinates가 담당)."""
    payload = dict(VALID_PAYLOAD)
    payload["stationLatitude"] = "0"
    payload["stationLongitude"] = "0"

    result, _model, _new_fields = validate_station(payload)
    assert result == ContractResult.VALID