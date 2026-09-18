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
    - BREAKING_CHANGE   : 필수 필드 누락, null, 또는 타입 불일치
                          (downstream 전파를 차단하고 ops.contract_violations에 기록)

이 레이어는 "구조를 믿을 수 있는가"만 검증한다. "값이 타당한가"(거치율 초과,
음수 재고 등)는 이 레이어의 책임이 아니고 dbt의 quarantine 레이어가 담당한다.
"""
from __future__ import annotations

from enum import Enum
from typing import Any

from pydantic import BaseModel, ConfigDict, ValidationError

# docs/api_spec.md에서 실제 라이브 호출로 확인한 필드/타입을 그대로 반영한다.
# 좌표만 JSON 숫자(float)로 오고, 나머지 수치형 필드는 전부 문자열로 온다는
# 비대칭성이 이 계약의 핵심이다 — 이걸 놓치면 정상 데이터를 오탐지하거나
# 반대로 진짜 이상을 놓친다.
REQUIRED_FIELDS = [
    "stationId", "stationName", "stationLatitude",
    "stationLongitude", "rackTotCnt", "parkingBikeTotCnt", "shared",
]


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
    영향받지 않는다. quarantine.quarantine_snapshots가 이미 이 방식(개별
    레코드 격리)을 쓰고 있으므로, Data Contract도 같은 철학을 따른다.
    """
    try:
        model = SeoulBikeStationContract.model_validate(payload)
    except ValidationError as e:
        errors = e.errors()
        first = errors[0]
        field_name = ".".join(str(p) for p in first["loc"]) if first["loc"] else None

        # missing(필드 자체가 없음)과 none은 Pydantic이 서로 다른 error type으로 구분해준다.
        if first["type"] == "missing":
            violation_type = "MISSING_FIELD"
        elif "none" in first["type"] or first.get("input") is None:
            violation_type = "NULL_VALUE"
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