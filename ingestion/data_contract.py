"""
Seoul Bike API — Data Contract Validation.

목적: 서울시 API의 스키마가 예상과 다르게 들어왔을 때, 잘못된 데이터가
Kafka/dbt/PostgreSQL downstream으로 퍼지는 것을 ingestion 단계에서 차단한다.

이 모듈은 collect_snapshot.py(Batch)와 kafka/producer.py(Near-real-time)
양쪽에서 공유한다. 두 경로가 각자 다른 검증 규칙을 갖게 되면 시간이 지나며
서로 달라지는 "contract drift"가 생기므로, 검증 로직은 반드시 이 한 곳에만 있어야 한다.

검증 결과는 세 가지로 분류한다 (docs/api_spec.md 참고):
    - VALID            : 계약을 완전히 만족
    - ADDITIVE_CHANGE   : 계약을 만족하지만, 계약에 없던 새 필드가 추가로 존재
                          (하위 호환 변경으로 간주 -> 통과시키되 관측 가능하게 로그)
    - BREAKING_CHANGE   : 필수 필드 누락, null, 타입 불일치, 또는 downstream 캐스팅이
                          실패할 값(비정수 문자열, nan/inf 등)
                          (downstream 전파를 차단하고 ops.contract_violations에 기록)

이 레이어는 "구조를 믿을 수 있는가"만 검증한다. "값이 타당한가"(거치율 초과,
음수 재고 등)는 이 레이어의 책임이 아니고 dbt의 quarantine 레이어가 담당한다.

주의(수정 이력, 2차): 초기 버전은 rackTotCnt/parkingBikeTotCnt/shared를 전부
"float()로 파싱 가능한 문자열"이라는 동일한 기준으로 검증했다. 그런데
stg_snapshots.sql을 다시 확인해보니 rackTotCnt/parkingBikeTotCnt는 ::int로,
shared/좌표는 ::numeric으로 캐스팅되고 있었다 — "10.5"는 float()로는 파싱되지만
Postgres의 ::int 캐스팅은 실패시킨다. 또한 float("nan"), float("inf")가
파이썬에서는 정상적으로 파싱되지만 Postgres numeric은 이런 값을 거부한다.
그래서 필드를 downstream 캐스팅 대상(정수 vs 소수)별로 나누고, 유한성(finite)
검사를 추가했다.
"""
from __future__ import annotations

import math
from enum import Enum
from typing import Any

from pydantic import BaseModel, ConfigDict, ValidationError, field_validator

REQUIRED_FIELDS = [
    "stationId", "stationName", "stationLatitude",
    "stationLongitude", "rackTotCnt", "parkingBikeTotCnt", "shared",
]

# dbt stg_snapshots.sql에서 ::int로 캐스팅되는 필드 — 정수 문자열만 허용해야 한다.
INTEGER_STRING_FIELDS = ["rackTotCnt", "parkingBikeTotCnt"]
# dbt stg_snapshots.sql에서 ::numeric으로 캐스팅되는 필드 — 소수는 허용하되 nan/inf는 차단.
DECIMAL_STRING_FIELDS = ["shared"]


class ContractResult(str, Enum):
    VALID = "VALID"
    ADDITIVE_CHANGE = "ADDITIVE_CHANGE"
    BREAKING_CHANGE = "BREAKING_CHANGE"


def _parse_finite_float(v: str) -> float:
    """숫자로 파싱하고, 유한한 값(nan/inf가 아님)인지 확인한다.
    실패 시 ValueError를 던진다 (Pydantic field_validator가 그대로 잡아 처리)."""
    try:
        f = float(v)
    except (TypeError, ValueError):
        raise ValueError(f"'{v}'는 숫자로 파싱할 수 없습니다")
    if not math.isfinite(f):
        raise ValueError(f"'{v}'는 유한하지 않은 값입니다 (nan/inf 불가)")
    return f


class SeoulBikeStationContract(BaseModel):
    model_config = ConfigDict(strict=True, extra="allow")

    stationId: str
    stationName: str
    stationLatitude: float | str   # 정상 좌표(float) 또는 미배정 상태("0", str) 둘 다 유효한 표현
    stationLongitude: float | str  # 실제 값의 타당성(0인지 아닌지)은 dbt quarantine의 "missing_coordinates"가 담당
    rackTotCnt: str    # dbt에서 ::int로 캐스팅됨
    parkingBikeTotCnt: str  # dbt에서 ::int로 캐스팅됨
    shared: str  # dbt에서 ::numeric으로 캐스팅됨

    @field_validator("rackTotCnt", "parkingBikeTotCnt")
    @classmethod
    def must_be_integer_string(cls, v: str) -> str:
        # 빈 문자열은 quarantine.quarantine_snapshots의 missing_or_zero_rack_total 등
        # 기존 "값이 없다" 카테고리가 담당하는 알려진 케이스다 (실제 fixture에서 재현 확인,
        # ST-81 사례).
        if v == "":
            return v
        f = _parse_finite_float(v)
        if f != int(f):
            raise ValueError(f"'{v}'는 정수가 아닙니다 (dbt에서 ::int로 캐스팅되는 필드)")
        return v

    @field_validator("shared")
    @classmethod
    def must_be_finite_decimal_string(cls, v: str) -> str:
        if v == "":
            return v
        _parse_finite_float(v)
        return v

    @field_validator("stationLatitude")
    @classmethod
    def latitude_must_be_realistic_or_unassigned(cls, v: float | str) -> float | str:
        """위도는 -90~90 범위여야 한다. "0"(미배정 표현)은 예외적으로 허용한다 —
        docs/api_spec.md에 명시된 대로, 신규 개설 대여소가 좌표 미배정 상태를
        "0"으로 표현하는 것은 알려진 정상 케이스이고 dbt quarantine의
        missing_coordinates가 담당하기 때문이다. 하지만 "999999" 같은 값은
        "0"과 달리 API의 알려진 특성이 아니라 명백한 오류이므로, 숫자로 파싱
        가능하다는 이유만으로 통과시키면 안 된다 (그렇지 않으면 core까지 조용히
        흘러들어가는 silent bad data가 된다)."""
        f = _parse_finite_float(str(v))
        if f == 0:
            return v
        if not (-90 <= f <= 90):
            raise ValueError(f"'{v}'는 위도로서 현실적인 범위(-90~90)를 벗어났습니다")
        return v

    @field_validator("stationLongitude")
    @classmethod
    def longitude_must_be_realistic_or_unassigned(cls, v: float | str) -> float | str:
        """경도는 -180~180 범위여야 한다. 나머지 로직은 위도와 동일하다."""
        f = _parse_finite_float(str(v))
        if f == 0:
            return v
        if not (-180 <= f <= 180):
            raise ValueError(f"'{v}'는 경도로서 현실적인 범위(-180~180)를 벗어났습니다")
        return v


class ContractViolation(Exception):
    """BREAKING_CHANGE일 때 호출부에 원인을 전달하기 위한 예외."""

    def __init__(self, violation_type: str, field_name: str | None, error_message: str, raw_payload: dict):
        self.violation_type = violation_type
        self.field_name = field_name
        self.error_message = error_message
        self.raw_payload = raw_payload
        super().__init__(error_message)


def validate_station(payload: dict[str, Any]) -> tuple[ContractResult, SeoulBikeStationContract | None, list[dict]]:
    """대여소 레코드 하나를 검증한다.

    Returns:
        (결과분류, 검증통과한 모델 또는 None, 새로 발견된 필드 목록)

    레코드 단위로 검증한다 — 300개 대여소 중 1개가 위반이어도 나머지는
    영향받지 않는다.
    """
    try:
        model = SeoulBikeStationContract.model_validate(payload)
    except ValidationError as e:
        errors = e.errors()
        first = errors[0]
        field_name = ".".join(str(p) for p in first["loc"]) if first["loc"] else None

        # missing(필드 자체가 없음)과 none은 Pydantic이 서로 다른 error type으로 구분해준다.
        # 숫자/정수/유한성 파싱 실패(우리가 추가한 field_validator)는 'value_error' 타입으로 온다.
        if first["type"] == "missing":
            violation_type = "MISSING_FIELD"
        elif "none" in first["type"] or first.get("input") is None:
            violation_type = "NULL_VALUE"
        elif first["type"] == "value_error":
            violation_type = "NON_NUMERIC_STRING"
        else:
            violation_type = "TYPE_MISMATCH"

        raise ContractViolation(
            violation_type=violation_type,
            field_name=field_name,
            error_message=first["msg"],
            raw_payload=payload,
        )

    known_fields = set(SeoulBikeStationContract.model_fields.keys())
    new_fields = sorted(set(payload.keys()) - known_fields)

    if new_fields:
        return ContractResult.ADDITIVE_CHANGE, model, new_fields
    return ContractResult.VALID, model, []


def validate_batch(rows: list[dict[str, Any]]) -> dict:
    """대여소 레코드 리스트 전체를 검증하고 요약을 반환한다.

    각 레코드는 독립적으로 판정된다 (레코드 단위 격리). 하나의 BREAKING_CHANGE가
    전체 배치를 멈추지 않는다.
    """
    valid_rows: list[dict] = []
    violations: list[dict] = []
    additive_fields_seen: set[str] = set()

    for row in rows:
        try:
            result, model, new_fields = validate_station(row)
        except ContractViolation as v:
            violations.append({
                "violation_type": v.violation_type,
                "field_name": v.field_name,
                "error_message": v.error_message,
                "raw_payload": v.raw_payload,
            })
            continue

        if result == ContractResult.ADDITIVE_CHANGE:
            additive_fields_seen.update(new_fields)

        valid_rows.append(model.model_dump())

    return {
        "valid_rows": valid_rows,
        "violations": violations,
        "additive_fields_seen": sorted(additive_fields_seen),
        "total": len(rows),
        "valid_count": len(valid_rows),
        "violation_count": len(violations),
    }