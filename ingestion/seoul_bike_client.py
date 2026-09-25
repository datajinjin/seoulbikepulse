"""
서울시 공공자전거(따릉이) 실시간 대여정보 API 클라이언트.

공식 엔드포인트: http://openapi.seoul.go.kr:8088/{API_KEY}/json/bikeList/{start}/{end}/
- 인증키는 서울 열린데이터광장(https://data.seoul.go.kr) 회원가입 후 무료로 발급받는다.
- 한 번에 최대 1,000건까지만 조회 가능 (전체 대여소 약 2,700여 개소 이상이므로 페이지네이션 필요).
- 응답 포맷: {"rentBikeStatus": {"RESULT": {"CODE": "INFO-000", ...}, "list_total_count": N, "row": [...]}}

이 프로젝트에서는 네트워크가 제한된 환경(샌드박스)에서도 파이프라인 로직을 검증할 수 있도록
TEST_MODE(로컬 fixture 사용)를 지원한다. 실제 운영/로컬 PC에서는 TEST_MODE=False로 실행하면
진짜 API를 호출한다.

주의(수정 이력): fetch_all_stations()는 초기 버전에서 row 목록만 반환하고
list_total_count(API가 스스로 보고하는 전체 대여소 수)는 버렸다. 그 결과
freshness_check.py가 "그 시간이 존재하는가"만 확인할 수 있었고, 2,734건 중
70건만 들어와도 "정상"으로 판정하는 partial snapshot 탐지 불가 문제가 있었다.
지금은 (row 목록, list_total_count) 튜플을 반환해 completeness 검증이
가능하도록 했다.
"""
from __future__ import annotations

import json
import os
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any

API_BASE = "http://openapi.seoul.go.kr:8088"
PAGE_SIZE = 1000
FIXTURE_PATH = Path(__file__).resolve().parent / "fixtures" / "bikeList_sample_response.json"


def _load_dotenv() -> None:
    """프로젝트 루트의 .env 파일을 읽어 환경변수로 등록한다.
    python-dotenv 같은 외부 의존성 없이 표준 라이브러리만으로 최소 구현했다."""
    env_path = Path(__file__).resolve().parent.parent / ".env"
    if not env_path.exists():
        return
    for line in env_path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, _, value = line.partition("=")
        key, value = key.strip(), value.strip()
        os.environ.setdefault(key, value)


_load_dotenv()


class SeoulBikeAPIError(Exception):
    pass


def _check_result_code(result: dict[str, Any]) -> None:
    """공식 문서 기준 결과 코드. INFO-000만 정상이며, 나머지는 재시도/알림 대상이다."""
    code = result.get("CODE")
    if code == "INFO-000":
        return
    messages = {
        "INFO-100": "인증키가 유효하지 않습니다.",
        "INFO-200": "해당하는 데이터가 없습니다.",
        "ERROR-300": "필수 요청 파라미터가 없습니다.",
        "ERROR-500": "서버 오류입니다.",
        "ERROR-600": "서버 데이터베이스 연결 오류입니다.",
        "ERROR-601": "SQL 쿼리 오류입니다.",
    }
    raise SeoulBikeAPIError(f"{code}: {messages.get(code, result.get('MESSAGE', 'Unknown error'))}")


def fetch_page(api_key: str, start: int, end: int, timeout: int = 10) -> tuple[list[dict], int]:
    """실제 API를 호출해 [start, end] 범위의 대여소 정보를 가져온다.
    반환값: (해당 페이지의 row 목록, API가 보고하는 전체 대여소 수 list_total_count)"""
    url = f"{API_BASE}/{api_key}/json/bikeList/{start}/{end}/"
    try:
        with urllib.request.urlopen(url, timeout=timeout) as res:
            if res.status != 200:
                raise SeoulBikeAPIError(f"HTTP {res.status}")
            body = json.loads(res.read().decode("utf-8"))
    except urllib.error.URLError as e:
        raise SeoulBikeAPIError(f"네트워크 오류: {e}") from e

    payload = body.get("rentBikeStatus")
    if payload is None:
        raise SeoulBikeAPIError(f"예상치 못한 응답 형식: {body}")

    _check_result_code(payload["RESULT"])
    return payload.get("row", []), payload.get("list_total_count", 0)


def fetch_page_fixture(start: int, end: int) -> tuple[list[dict], int]:
    """TEST_MODE용: 로컬 fixture 파일을 읽어 실제 API 응답과 동일한 구조를 재현한다.
    반환값: (해당 페이지의 row 목록, list_total_count)"""
    with FIXTURE_PATH.open("r", encoding="utf-8") as f:
        body = json.load(f)
    all_rows = body["rentBikeStatus"]["row"]
    total_count = body["rentBikeStatus"].get("list_total_count", len(all_rows))
    rows = all_rows[max(start - 1, 0):end]
    return rows, total_count


def fetch_all_stations(
    api_key: str | None = None, test_mode: bool | None = None,
) -> tuple[list[dict], int]:
    """전체 대여소 목록을 페이지네이션하며 수집한다 (최대 1,000건씩).
    test_mode가 None이면 환경변수 BIKE_API_TEST_MODE로 판단한다 (기본 True — 안전한 기본값).

    반환값: (수집한 전체 row 목록, API가 보고하는 list_total_count)
    """
    if test_mode is None:
        test_mode = os.environ.get("BIKE_API_TEST_MODE", "true").lower() != "false"

    all_rows: list[dict] = []
    list_total_count = 0
    start, end = 1, PAGE_SIZE
    while True:
        if test_mode:
            rows, list_total_count = fetch_page_fixture(start, end)
        else:
            if not api_key:
                raise SeoulBikeAPIError("실제 API 호출에는 --api-key가 필요합니다.")
            rows, list_total_count = fetch_page(api_key, start, end)
            time.sleep(0.3)

        all_rows.extend(rows)
        if len(rows) < PAGE_SIZE:
            break
        start += PAGE_SIZE
        end += PAGE_SIZE
        if start > 5000:
            break

    return all_rows, list_total_count


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser()
    parser.add_argument("--api-key", default=os.environ.get("SEOUL_BIKE_API_KEY"))
    parser.add_argument("--live", action="store_true", help="실제 API 호출 (기본은 fixture 사용)")
    args = parser.parse_args()

    stations, list_total_count = fetch_all_stations(api_key=args.api_key, test_mode=not args.live)
    print(f"[seoul_bike_client] fetched {len(stations)} stations (list_total_count={list_total_count}, live={args.live})")
    if stations:
        print(json.dumps(stations[0], ensure_ascii=False, indent=2))