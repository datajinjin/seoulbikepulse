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
    - BREAKING_CHANGE   : 필수 필드 누락, null, 타입 불일치, 또는 numeric-string
                          필드에 숫자로 파싱 불가능한 값
                          (downstream 전파를 차단하고 ops.contract_violations에 기록)

이 레이어는 "구조를 믿을 수 있는가"만 검증한다. "값이 타당한가"(거치율 초과,
음수 재고 등)는 이 레이어의 책임이 아니고 dbt의 quarantine 레이어가 담당한다.

주의(수정 이력): 초기 버전에서는 rackTotCnt/parkingBikeTotCnt/shared를 단순히
str로만 선언해, "unknown"이나 "abc" 같은 값도 VALID로 통과시키는 구멍이 있었다.
그런데 stg_snapshots.sql이 이 필드들을 ::int, ::numeric으로 캐스팅하기 때문에,
이런 값 하나가 downstream으로 흘러가면 quarantine으로 격리되는 게 아니라
dbt 모델 전체가 SQL 에러로 실패할 수 있었다. field_validator로 "숫자로 파싱
가능한 문자열인지"까지 검증하도록 강화해 이 구멍을 막았다.
"""
from __future__ import annotations

from enum import Enum
from typing import Any

from pydantic import BaseModel, ConfigDict, ValidationError, field_validator

REQUIRED_FIELDS = [
    "stationId", "stationName", "stationLatitude",
    "stationLongitude", "rackTotCnt", "parkingBikeTotCnt", "shared",
]

# 이 필드들은 문자열 타입이지만 숫자를 담는다("10", "-3", "10.5" 등).
# "unknown", "abc" 같은 파싱 불가능한 값은 여기서 BREAKING_CHANGE로 막아야
# downstream의 ::int, ::numeric 캐스팅이 안전해진다.
NUMERIC_STRING_FIELDS = ["rackTotCnt", "parkingBikeTotCnt", "shared"]


class ContractResult(str, Enum):
    VALID = "VALID"
    ADDITIVE_CHANGE = "ADDITIVE_CHANGE"
    BREAKING_CHANGE = "BREAKING_CHANGE"


class SeoulBikeStationContract(BaseModel):
    model_config = ConfigDict(strict=True, extra="allow")

    stationId: str
    stationName: str
    stationLatitude: float | str   # 정상 좌표(float) 또는 미배정 상태("0", str) 둘 다 유효한 표현
    stationLongitude: float | str  # 실제 값의 타당성(0인지 아닌지)은 dbt quarantine의 "missing_coordinates"가 담당
    rackTotCnt: str
    parkingBikeTotCnt: str
    shared: str

    @field_validator("rackTotCnt", "parkingBikeTotCnt", "shared")
    @classmethod
    def must_be_numeric_string(cls, v: str, info) -> str:
        # 빈 문자열은 quarantine.quarantine_snapshots의 missing_or_zero_rack_total 등
        # 기존 "값이 없다" 카테고리가 담당하는 알려진 케이스다 (실제 fixture에서 재현 확인,
        # ST-81 사례). Contract는 이걸 통과시키고, "unknown", "abc" 같은 진짜 예상 밖의
        # 파싱 불가능한 값만 차단한다.
        if v == "":
            return v
        try:
            float(v)
        except (TypeError, ValueError):
            raise ValueError(f"'{v}'는 숫자로 파싱할 수 없는 문자열입니다 (numeric-string이어야 함)")
        return v

    @field_validator("stationLatitude", "stationLongitude")
    @classmethod
    def coordinate_str_must_be_numeric(cls, v: float | str) -> float | str:
        # float로 온 경우는 이미 유효한 숫자다. str로 온 경우("0" 같은 미배정 표현)만
        # 검증한다 — "hello" 같은 값이 str 경로로 몰래 통과하는 것을 막는다.
        if isinstance(v, str):
            try:
                float(v)
            except (TypeError, ValueError):
                raise ValueError(f"'{v}'는 숫자로 파싱할 수 없는 좌표 문자열입니다")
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
        # numeric-string 파싱 실패(우리가 추가한 field_validator)는 'value_error' 타입으로 온다.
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