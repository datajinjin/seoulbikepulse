# 서울시 공공자전거(따릉이) 실시간 대여정보 API 스펙

- 데이터 출처: [서울 열린데이터광장 - 서울시 공공자전거 따릉이 실시간 대여정보](https://data.seoul.go.kr/dataList/OA-15493/A/1/datasetView.do)
- 인증키 발급: data.seoul.go.kr 회원가입 후 마이페이지 > 인증키 신청에서 무료 발급 (개발계정 기준 트래픽 제한 있음)
- 엔드포인트: `http://openapi.seoul.go.kr:8088/{인증키}/json/bikeList/{시작}/{종료}/`
- 한 번에 최대 1,000건 조회 가능 (전체 대여소가 약 2,700여 개소이므로 페이지네이션 필수)

## 응답 포맷 (Envelope)

```json
{
  "rentBikeStatus": {
    "list_total_count": 2748,
    "RESULT": { "CODE": "INFO-000", "MESSAGE": "정상 처리되었습니다" },
    "row": [ { "...": "..." } ]
  }
}
```

- `RESULT.CODE`가 `INFO-000`이 아니면 실패로 간주해야 한다 (`INFO-100`=인증키 오류, `ERROR-500`=서버 오류 등).

## row(대여소) 필드 — ✅ 실제 API 키로 라이브 호출하여 검증 완료

**중요: 필드마다 타입이 다르다. 전부 문자열이 아니고, 전부 숫자도 아니다.**

실제 응답 예시:
```json
{
  "stationId": "ST-299",
  "stationName": "299. 서대문구 주민센터 앞",
  "stationLatitude": 37.576547,
  "stationLongitude": 126.93549,
  "rackTotCnt": "10",
  "parkingBikeTotCnt": "7",
  "shared": "70.0"
}
```

| 필드명 | 실제 타입 | 설명 |
|---|---|---|
| `stationId` | **문자열** | 대여소 ID (예: `"ST-299"`) |
| `stationName` | **문자열** | 대여소명 |
| `stationLatitude` | **숫자(float)** ⚠️ 따옴표 없음 | 위도 |
| `stationLongitude` | **숫자(float)** ⚠️ 따옴표 없음 | 경도 |
| `rackTotCnt` | **문자열** ⚠️ 숫자값이지만 따옴표 있음 | 거치대 총 개수(정원) |
| `parkingBikeTotCnt` | **문자열** ⚠️ 숫자값이지만 따옴표 있음 | 거치된 자전거 수(대여 가능 수) |
| `shared` | **문자열** | 거치율(%) = parkingBikeTotCnt / rackTotCnt * 100 |

**왜 이걸 강조하는가**: 좌표(위도/경도)만 JSON 숫자 타입으로 오고, 나머지 수치형 필드(rackTotCnt, parkingBikeTotCnt, shared)는 전부 문자열로 온다. 이 비대칭성을 놓치고 전체를 문자열 또는 전체를 숫자로 가정하면, Data Contract 검증(`ingestion/data_contract.py`)에서 정상 데이터를 오탐지하거나, 반대로 실제 타입 이상(예: 좌표가 문자열로 잘못 옴)을 놓치게 된다.

## 이 API에서 실제로 발생하는 데이터 품질 문제

1. **거치율 계산 오류**: `parkingBikeTotCnt > rackTotCnt`인 경우가 실제로 존재한다 (일시적 재고 초과 적재, 시스템 동기화 지연).
2. **음수 값**: 드물지만 `parkingBikeTotCnt`가 음수로 내려오는 경우가 보고된다 (상류 시스템 버그).
3. **좌표 누락**: 신규 개설 대여소는 `stationLatitude/Longitude`가 `0` 또는 빈 문자열로 내려오는 경우가 있다.
4. **페이지네이션 중복**: 1,000건 단위로 나눠 호출하는 동안 대여소가 추가/삭제되면 경계에서 중복 또는 누락이 발생할 수 있다.
5. **폐쇄 대여소의 유령 데이터**: 운영 종료된 대여소가 한동안 계속 응답에 포함되는 경우가 있다.

이 다섯 가지는 위에서 정의한 필드 타입/필수값을 전부 지킨 채로 발생하는 **"값의 타당성" 문제**다 — 즉 Data Contract 검증은 통과하지만, 비즈니스 규칙(dbt `quarantine.quarantine_snapshots`)에서 걸러야 하는 문제들이다.

## 데이터 검증 레이어 구분

이 프로젝트는 검증을 두 층으로 명확히 분리한다:

| 레이어 | 위치 | 검증 대상 | 위반 시 |
|---|---|---|---|
| **Data Contract** | `ingestion/data_contract.py` (ingestion 직후) | 필수 필드 존재 여부, 타입 일치 여부 ("구조를 믿을 수 있는가") | `ops.contract_violations`에 기록, downstream 전파 차단 |
| **Business Rule (Quarantine)** | dbt `quarantine.quarantine_snapshots` | 거치율 초과, 음수값, 좌표 누락 등 ("구조는 맞는데 값이 이상한가") | `quarantine.quarantine_snapshots`에 격리, core에는 미반영 |

예를 들어 `stationId`가 아예 없으면 Data Contract 위반이고, `stationId`는 있는데 `parkingBikeTotCnt`가 `-3`이면 Business Rule(Quarantine) 위반이다.

## 이 프로젝트에서 이 API를 사용하는 방식

이 API는 "현재 스냅샷"만 제공하고 과거 이력이나 실시간 push는 지원하지 않는다. 따라서:
- **Batch**: 매시 정각 폴링 → Data Contract 검증 → 스냅샷 적재 → 일별 대여소 이용률 통계 Mart 구성
- **Near-real-time**: 짧은 주기(예: 1분)로 폴링하며 Data Contract 검증을 거친 스냅샷만 Kafka에 흘려보내고, "특정 대여소가 N회 연속 자전거 0대"인 상황을 즉시 탐지(재고 고갈 알림). 이 API는 push 이벤트를 지원하지 않으므로 진짜 이벤트 스트리밍은 아니다.

Batch와 Near-real-time 두 경로 모두 동일한 `ingestion/data_contract.py`를 공유해, 두 경로의 검증 규칙이 시간이 지나며 서로 달라지는("contract drift") 것을 방지한다.