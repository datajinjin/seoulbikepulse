# SeoulBikePulse

**서울시 공공자전거(따릉이) 외부 실시간 데이터를 안정적으로 수집하고, 데이터 품질·중복·누락·장애를 처리하면서 Batch 및 Near-real-time 파이프라인을 자동 복구까지 운영하는 데이터 플랫폼**

> 이 프로젝트의 핵심은 "불완전한 외부 데이터 소스를 신뢰 가능한 데이터 플랫폼으로 만드는 것"입니다. 공공 API 특유의 결측, 스키마 변화, 값의 이상을 실제로 재현하고, 그때마다 설계를 검증·수정한 과정 자체를 기록으로 남겼습니다.

---

## 0. 이 프로젝트가 왜 흔한 "공공 API 프로젝트"와 다른가

다른 데이터 엔지니어(LLM 기반 리뷰 포함)의 냉정한 피드백을 여러 차례 받아 실제로 코드를 뜯어고쳤습니다. 이 과정 자체가 이 프로젝트의 일부입니다. 두 차례의 리뷰가 지적한 문제 대부분을 실제로 재현하며 고쳤습니다.

**1차 리뷰 (아키텍처/버전 관련)**

| 지적 | 무엇을 고쳤는가 |
|---|---|
| "1분 폴링+Kafka는 진짜 Streaming이 아니다" | 용어를 "Near-real-time polling pipeline"으로 정정 |
| "SCD2가 억지스럽다" | SCD2 대상을 실시간 재고가 아니라 대여소 마스터 메타데이터로 교체 |
| "Kafka 4.0부터 ZooKeeper가 제거됐다" | KRaft 모드로 전환 |
| "confluentinc/cp-kafka:7.6.0은 실제로 Kafka 3.6이다" | `apache/kafka:4.3.1` 공식 이미지로 재전환, E2E 재검증 |
| "Airflow 2.9.3은 구버전이다" | Airflow 3.3.1로 마이그레이션, 9개 이슈 해결 |
| "Batch DAG가 --live 없이 항상 fixture만 수집한다" | Airflow Variable(`seoulbikepulse_live_mode`)로 실제 전환 가능하게 구현, 실제 라이브 호출 검증 |
| "freshness_check가 관측 범위 밖 결측을 못 잡는다" | expected_hours 기반으로 재설계, 하루 전체 결측도 정확히 판정하도록 재현 검증 |
| "Data Contract가 'unknown' 등 파싱 불가능한 값을 통과시킨다" | numeric-string 검증 추가 |
| "Kafka consumer 상태가 메모리에만 있고 alert 중복 방지가 무의미하다" | `ops.stockout_state` 테이블로 영속화, 유니크 키를 구간 시작 시각으로 고정 |
| "ADDITIVE_CHANGE가 로그로만 남는다" | `ops.contract_violations`에 영속 기록 |
| "CI의 --exit-zero로 lint gate가 무의미하다" | 실제 25건 lint 오류 수정 후 --exit-zero 제거 |

**2차 리뷰 (더 깊은 failure semantics)**

| 지적 | 무엇을 고쳤는가 |
|---|---|
| **"rackTotCnt='10.5'/'nan'/'inf'도 numeric-string 검증을 통과해 downstream ::int 캐스팅이 깨질 수 있다"** | **필드를 dbt 캐스팅 대상(정수 vs 소수)별로 세분화하고 유한성(finite) 검사 추가, 5개 회귀 테스트로 검증** |
| **"Kafka consumer의 state update와 alert insert가 별도 트랜잭션이라, 그 사이 죽으면 alert가 영원히 유실될 수 있다 (count==threshold)"** | **하나의 트랜잭션으로 원자화, count>=threshold로 완화해 재현 검증** |
| **"live 모드+Airflow catchup 시 현재 API 응답을 과거 시각인 것처럼 기록해 데이터를 위조할 위험이 있다"** | **observed_at(실제 호출 시각)과 scheduled_for(논리적 시각)를 분리하고, 위험 상황을 LiveCatchupNotAllowedError로 명시적 차단, 실제 재현 검증** |
| **"raw가 append-only라고 주장하지만 실제로는 파일 덮어쓰기 + DB delete-insert"** | **"idempotent overwrite"로 정확히 재정의, observed_at 컬럼을 DB 스키마에도 반영** |
| **"docs 곳곳에 구버전 설명, Dockerfile의 FAB provider 업그레이드가 불필요한 의존성일 가능성"** | **architecture/interview_questions/sample_run_output 전부 재작성, FAB provider 실제로 제거해 DAG 인식·인증 정상 작동 확인** |

## 1. 가장 강조하고 싶은 부분: 결측 구간 자동 감지 + 자동 복구 (Self-Healing)

이 API는 과거 시점 데이터를 조회하는 기능을 제공하지 않는다. 따라서 자동 복구는 두 가지로 명확히 구분해서 동작한다:

- **재생(Replay) 가능한 결측**: raw 원본(JSONL)이 이미 디스크에 존재하지만 Postgres 적재 단계에서만 실패한 경우 — 원본을 그대로 재적재해 복구한다. **API를 다시 호출하지 않는다.**
- **영구 결측(Unrecoverable Gap)**: raw 원본 자체가 존재하지 않는 경우 — 값을 지어내지 않고, `ops.data_gaps` 테이블에 명시적으로 기록한다.

**결측 판정 기준(재설계)**: 초기 버전은 "관측된 시간(min~max)" 범위 안에서만 결측을 찾았다. 이 방식은 (1) 하루 전체가 실패해 관측값이 0건이면 "결측 없음"과 구분되지 않았고, (2) 가장 최근 시간대가 통째로 빠지면 발견할 수 없었다. 지금은 "지금 시각 기준으로 이미 지나갔어야 하는 시간대(expected_hours)"를 먼저 계산하고 실제 관측치와 차집합한다. 하루 전체가 비어 있는 케이스를 실제로 재현해, 24시간 전부가 정확히 결측으로 잡히는 것을 확인했다.

시나리오 1: 재생 가능한 결측
[freshness_check] 2026-09-16: 재생 가능한 결측 -> [10] (raw 원본 존재, 재적재로 복구)
[auto_recover] 2026-09-16: recoverable 1건 재생 완료, unrecoverable 0건 영구 결측으로 기록됨
[freshness_check] 2026-09-16: 결측 없음 ← 재검증 통과

시나리오 2: 하루 전체 결측
[freshness_check] 2026-09-10: 영구 결측 -> [0, 1, 2, ..., 23] (raw 원본 없음, 복구 불가)


**핵심**: 이 시스템은 "복구했다"고 거짓으로 claim하지 않는다.

## 2. Project Overview

서울시 공공자전거 실시간 대여소 API를 매시 폴링해 이용률 통계를 산출하고(Batch), 1분 단위로 더 자주 폴링해 "자전거가 없는 대여소"를 즉시 탐지합니다(Near-real-time).

## 3. Architecture

```text
                Seoul Bike API
                      │
                      ▼
              Data Contract (Pydantic, 필드별 세분화 검증)
                      │
          ┌───────────┼───────────┐
          │           │           │
        VALID     ADDITIVE     BREAKING
          │        CHANGE       CHANGE
          │           │           │
          ▼           ▼           ▼
       Continue   WARN+Continue  ops.
          │        (영속 기록)  contract_violations
          │                       │
     ┌────┴────┐                  X (downstream 차단)
     ▼         ▼
   Batch      Kafka
     │       (KRaft, Apache Kafka 4.3.1)
     ▼            │
    raw            ▼
 (idempotent   Stockout Consumer (연속 3회+ 탐지, 트랜잭션 원자화) → 실시간 알림
  overwrite)
     ▼
    dbt
     │
 ┌───┴────────────┐
 ▼                ▼
core          quarantine
     │
     ▼
seoulbikepulse_freshness_monitor (매시 30분)
결측 자동 감지(expected_hours 기반) → auto_recover 자동 트리거
     │
     ▼
ops.pipeline_metrics (실제 태스크 상태 기반 Observability)
```

**"Streaming"이 아니라 "Near-real-time polling"이라고 부르는 이유**: 이 API는 push 방식 이벤트를 제공하지 않는다.

**Kafka는 Apache Kafka 4.3.1 공식 이미지, KRaft(ZooKeeper-free) 모드로 구성했다.** 처음에는 `confluentinc/cp-kafka:7.6.0` 이미지로 KRaft를 구성했으나, 이 이미지가 실제로는 Apache Kafka 3.6 기반이라는 것을 확인하고 재전환했다.

**라이브/테스트 모드**: `seoulbikepulse_batch` DAG는 기본적으로 fixture 기반 시뮬레이션으로 동작한다. Airflow Variable `seoulbikepulse_live_mode`를 `true`로 설정하면 실제 서울시 API를 호출하도록 전환된다.

## 4. 실제 API 정보

- 출처: [서울 열린데이터광장 — 공공자전거 따릉이 실시간 대여정보](https://data.seoul.go.kr/dataList/OA-15493/A/1/datasetView.do)
- **실제 API 키로 라이브 호출까지 검증 완료.** 대여소 2,734개소를 정상적으로 수신했고, 필드명이 실제 응답과 100% 일치함을 확인했다. (fixture는 이 실제 응답 구조를 그대로 재현하되, 대여소 수는 검증용으로 301개소로 축소했다.)
- **필드마다 타입이 다르다는 것도 실측으로 확인했다**: 좌표는 JSON 숫자(float)로 오고, `rackTotCnt`/`parkingBikeTotCnt`(::int로 캐스팅됨)와 `shared`(::numeric으로 캐스팅됨)는 문자열로 온다. 상세는 `docs/api_spec.md` 참고.

### observed_at / scheduled_for 분리

`--live` 모드에서 Airflow catchup으로 과거 logical_date를 실행하면, "지금 호출한 API 응답"을 "과거 시각에 관측한 것"처럼 기록해 데이터를 위조할 위험이 있었다 — 이 API가 과거 시점 조회를 지원하지 않는다는 핵심 전제와 정면으로 모순되는 문제였다. 지금은 `observed_at`(API를 실제로 호출한 현재 시각)과 `scheduled_for`(Airflow의 논리적 배치 시각)를 분리해서 각각 raw 데이터와 DB에 기록하고, live 모드에서 둘 사이 간격이 1시간을 넘으면 `LiveCatchupNotAllowedError`로 즉시 차단한다.

live 모드 + 과거 logical_date 실행 시:
LiveCatchupNotAllowedError: live 모드에서 과거 logical_date(scheduled_for=2026-09-01T08:00:00+00:00)
로 실행할 수 없습니다. 이 API는 과거 시점 조회를 지원하지 않으므로, 지금
(observed_at=2026-09-20T10:40:12+00:00) 호출한 응답을 과거 시각인 것처럼 기록하면
데이터가 위조됩니다.


## 5. 데이터 모델 — SCD2

`dim_station`은 실시간 재고가 아니라 대여소 마스터 메타데이터를 기준으로 SCD2를 적용합니다. 이 마스터 데이터는 실제 서울시가 정원/관할 변경 이력을 별도 API로 제공하지 않기 때문에 `build_station_master.py`로 직접 생성한 synthetic 검증용 데이터다 — 이 구분을 숨기지 않는다.

| 이벤트 | 검증 결과 |
|---|---|
| ST-5 대여소 증설 (정원 10→30) | valid_from/valid_to로 정확히 분리 확인 |
| ST-120 대여소 폐쇄 | is_closed=true 전환, 폐쇄 이후 유령 데이터 포착 |
| ST-200 관할 자치구 재조정 | district 변경 이력 정확히 추적 |

## 6. Airflow 2.9.3 → 3.3.1 마이그레이션

| # | 문제 | 원인 | 해결 |
|---|---|---|---|
| 1 | 이미지 미스매치 | 2.9.3 → 3.3.1 버전 변경 | Dockerfile 이미지 태그 교체 |
| 2 | `webserver` 명령어 인식 안 됨 | 3.x부터 `api-server`로 개명 | `command: api-server` |
| 3 | `find_role` AttributeError | FAB 기반 `users create`가 신규 보안 관리자와 비호환 | Simple Auth Manager 전환 |
| 4 | 401 Unauthorized | 비밀번호 자동 생성 방식으로 변경됨 | 생성 파일에서 실제 비밀번호 확인 |
| 5 | DAG 0개 표시 | DAG 파싱이 Scheduler에서 분리됨 | `airflow-dag-processor` 서비스 추가 |
| 6 | `Variable does not exist` | 볼륨 재생성으로 유실 | `airflow variables set` 재등록 |
| 7 | `execution_date is undefined` | 3.x부터 완전히 제거, `logical_date`로 대체 | 전체 치환 |
| 8 | Deprecated import 경고 | 구 경로 사용 | `airflow.sdk` 등으로 갱신 |
| 9 | dbt profiles.yml 파싱 에러 | Windows 인코딩 손상 | base64로 컨테이너에 직접 재작성 |
| 10 | `dag_run.get_task_instance()` 미지원 | Airflow 3.x Task SDK의 dag_run은 read-only 모델 | `TaskInstance` ORM 세션으로 직접 조회하는 `@task` 콜백으로 전환 |

**추가로 발견한 불필요한 의존성**: Simple Auth Manager로 전환했음에도 `apache-airflow-providers-fab`을 별도로 `--upgrade`하고 있었다. 실제로 이 줄을 제거하고 재빌드해, DAG 인식(3개, 중복 없음)과 인증(admin/admin)이 여전히 정상 작동하는 것을 확인한 뒤 완전히 제거했다.

## 7. dbt 1.8.7 → 1.9.4 업그레이드

Airflow 3.x가 최신 `apache-airflow-providers-fab`을 요구하면서 protobuf 버전이 연쇄적으로 올라갔고, dbt 1.8.7과 충돌해 리포팅 단계 에러가 발생했다. 1.9.4로 올려 해결, `dbt run`/`dbt test` 완전 무결점 실행을 확인했다.

## 8. Observability — 실제 파이프라인 상태를 정확히 반영하도록 재설계

`monitoring/metrics_recorder.py`가 `seoulbikepulse_batch`(시간 단위)와 `seoulbikepulse_freshness_monitor`(일 단위) 양쪽에 연결되어, ingested/quarantine 건수·비율, freshness 상태, 처리 시간을 `ops.pipeline_metrics`에 자동 기록한다.

**초기 버전의 3가지 문제와 수정:**
- `processing_latency_sec`가 전체 파이프라인 시간이 아니라 이 스크립트 자신의 SQL count 쿼리 시간만 측정했다 → DAG가 실제 소요 시간을 계산해 명시적으로 전달하도록 변경.
- `status`가 CLI 기본값에 의존해 파이프라인이 실패해도 항상 성공으로 찍혔다 → DAG가 `TaskInstance`를 직접 조회해 실제 태스크 상태를 전달. 실제로 태스크를 실패시켜 `status=failed`가 정확히 기록되는 것을 확인했다.
- `recovery_attempted`가 복구 성공 시 `is_gap=False`와 결합되어 항상 `False`로 남았다 → DAG가 넘긴 값을 그대로 저장.

dag_id | batch_dt | status | processing_latency_sec | recovery_attempted
seoulbikepulse_batch | 2026-08-31 | failed | 802.36 | f


## 9. Data Contract — 외부 API 스키마 변경으로부터 downstream 보호

**목적**: 서울시 API의 스키마가 예상과 다르게 들어왔을 때, 잘못된 데이터가 Kafka/dbt/PostgreSQL downstream으로 퍼지는 것을 ingestion 단계에서 차단한다.

### 왜 dbt quarantine과 다른 레이어가 필요한가

| 레이어 | 검증 대상 | 예시 | 위반 시 |
|---|---|---|---|
| **Data Contract** (`ingestion/data_contract.py`) | 필수 필드 존재, 타입 일치, downstream 캐스팅 안전성 | `stationId` 누락, `rackTotCnt="unknown"` | `ops.contract_violations`에 기록, downstream 전파 차단 |
| **Business Rule** (dbt `quarantine.quarantine_snapshots`) | 값의 타당성 | 거치율 초과, 음수 재고, 좌표 0 | `quarantine.quarantine_snapshots`에 격리 |

### numeric-string 검증 필드별 세분화 (재설계)

초기 버전은 `rackTotCnt`, `parkingBikeTotCnt`, `shared`를 전부 "float()로 파싱 가능한 문자열"이라는 동일한 기준으로 검증했다. 그런데 `stg_snapshots.sql`을 다시 확인해보니 `rackTotCnt`/`parkingBikeTotCnt`는 `::int`로, `shared`/좌표는 `::numeric`으로 캐스팅되고 있었다 — `"10.5"`는 `float()`로는 파싱되지만 Postgres의 `::int` 캐스팅은 실패시키고, `float("nan")`/`float("inf")`도 파이썬에서는 정상 파싱되지만 Postgres numeric은 이런 값을 거부한다. 필드를 downstream 캐스팅 대상별로 나누고 유한성 검사를 추가했다:

rackTotCnt="10.5" (::int 대상): BLOCKED (NON_NUMERIC_STRING)
rackTotCnt="nan": BLOCKED
rackTotCnt="inf": BLOCKED
shared="10.5" (::numeric 대상, 소수 허용): PASS
shared="nan": BLOCKED
stationLatitude="nan": BLOCKED
rackTotCnt="-3" (구조는 정상, quarantine이 값의 타당성을 담당): PASS


이 강화 과정에서, 빈 문자열(`rackTotCnt=""`)이 Contract에서 새로 차단되면서 기존 quarantine의 `missing_or_zero_rack_total` 사유를 가로채는 것을 발견했다. 빈 문자열은 API가 실제로 보내는 알려진 케이스이므로, Contract는 이를 통과시키고 quarantine이 계속 담당하도록 재조정했다. 이 경험은 검증 레이어를 하나 더 추가하는 것 자체가 레이어 간 충돌이라는 새로운 종류의 버그를 만들 수 있다는 것을 보여준다.

### ADDITIVE_CHANGE도 영속 기록

초기 버전은 계약에 없던 새 필드 발견 시 `print()`로만 남겨, 컨테이너 로그가 사라지면 이력도 함께 사라졌다. 지금은 `ops.contract_violations`에 `violation_type='ADDITIVE_CHANGE'`로 영속 기록한다.

### 공용 모듈 — Batch와 Kafka 양쪽이 같은 계약을 공유

`ingestion/data_contract.py` 하나를 `collect_snapshot.py`(Batch)와 `kafka/producer.py`(Near-real-time) 양쪽이 공유한다.

### 테스트 — 11개 시나리오 자동 검증

`tests/test_data_contract.py`가 GitHub Actions CI에서 매번 실행된다:

| # | 시나리오 | 기대 결과 |
|---|---|---|
| 1 | 정상 payload | PASS |
| 2 | 필수 필드 누락 | REJECT (MISSING_FIELD) |
| 3 | 타입 불일치 | REJECT (TYPE_MISMATCH) |
| 4 | 예상 못한 새 필드 | WARN + PASS (ADDITIVE_CHANGE) |
| 5 | null 값 | REJECT (NULL_VALUE, missing과 구분) |
| 6 | 배치 내 위반 레코드 격리 | 정상 레코드는 영향받지 않고 개별 분리 |
| 7 | rackTotCnt="10.5" (정수 필드에 소수) | REJECT |
| 8 | rackTotCnt="nan" | REJECT |
| 9 | rackTotCnt="inf" | REJECT |
| 10 | shared="10.5" (소수 필드는 허용) | PASS |
| 11 | 좌표="nan" | REJECT |

## 10. Kafka Consumer — 상태 영속화와 Idempotent Alert

초기 버전은 두 가지 결함이 있었다:
1. `consecutive_zero` 연속 카운트가 Python 프로세스 메모리에만 있어, consumer가 재시작되면 카운트가 사라졌다.
2. `ops.realtime_alerts`의 UNIQUE 제약이 `detected_at=now()`로 매번 다른 값이 들어가, 사실상 중복 방지 역할을 하지 못했다.

이를 `ops.stockout_state` 테이블 영속화 + "연속 구간 시작 시각"을 유니크 키로 고정해 해결했다.

### Transaction 원자성 (2차 수정)

리뷰가 지적한 대로, state update가 커밋된 직후 alert insert 전에 consumer가 죽으면 `count == threshold`(정확히 일치) 조건 때문에 alert가 영원히 유실될 수 있었다. state update와 alert insert를 **하나의 트랜잭션**으로 묶고, 조건을 `count >= threshold`로 완화했다. producer를 두 번 실행해 station당 alert 건수가 항상 1로 유지되는 것으로 재실행 안전성을 검증했다. 다만 완전한 exactly-once(메시지 자체를 통째로 놓치는 경우)까지는 아직 보장하지 못한다는 한계도 인지하고 있다.

## 11. 실제로 실행하고 검증한 것 (Evidence)

| 검증 항목 | 결과 |
|---|---|
| Idempotent load (idempotent overwrite) | 재적재해도 건수 동일 |
| dbt run/test | 전부 성공, 부가 에러 없음 |
| Self-Healing (하루 전체 결측 포함) | 재생 가능/영구 결측/하루 전체 결측 시나리오 모두 실제 재현 및 검증 |
| 실제 API 키 라이브 호출 (수동 + Airflow Variable 전환) | 2,734개 대여소 실제 수신, 필드명·타입 100% 검증 |
| live 모드 + catchup 위조 방지 | LiveCatchupNotAllowedError 실제 발생 확인 |
| Kafka 4.3.1(KRaft) E2E + Idempotent alert + Transaction 원자성 | producer→Kafka→consumer→Postgres 알림, 재실행 시 중복 없음까지 확인 |
| Airflow 3.3.1 마이그레이션 (10개 이슈 + FAB provider 제거) | 3개 DAG 전부 실제 태스크 실행 검증, 중복 없음 확인 |
| Observability (실제 status/duration 반영) | 실패 케이스에서 status=failed 정확히 기록되는 것까지 확인 |
| Data Contract (필드별 numeric-string 검증) | 11개 시나리오 실전 검증, quarantine 경계 재조정까지 확인 |
| CI lint gate (`--exit-zero` 제거) | 실제 lint 오류 27건(1차 25건 + 2차 2건) 전부 수정, 무결점 통과 |
| pytest | 15개(Data Contract 11 + ingestion 4) 전부 PASS |
| GitHub Actions CI | Success 확인 |

## 12. Tech Stack

Python, PostgreSQL, **Airflow 3.3.1**, **dbt-core 1.9.4**, **Apache Kafka 4.3.1 (공식 이미지, KRaft mode)**, **Pydantic (Data Contract)**, Docker, GitHub Actions.

Spark는 의도적으로 넣지 않았습니다 — 이유는 [`docs/tradeoffs.md`](docs/tradeoffs.md) 참고.

## 13. Repository Structure

```text
seoulbikepulse/
├── ingestion/
│   ├── data_contract.py        # Pydantic 기반 Data Contract, 필드별 세분화 검증
│   └── collect_snapshot.py     # observed_at/scheduled_for 분리, live catchup 차단
├── airflow/dags/
├── dbt/seoulbikepulse/models/{staging,core,marts}/
├── kafka/
│   ├── producer.py             # data_contract.py 공유
│   └── consumer_stockout_detection.py  # 상태 영속화 + 트랜잭션 원자화
├── data_quality/
├── monitoring/
├── tests/
│   └── test_data_contract.py   # 11개 시나리오, CI에서 자동 실행
├── docs/
├── docker/
├── .github/workflows/
├── docker-compose.yml
├── Makefile
├── pyproject.toml               # ruff lint 설정
├── .env.example                 # 실제 키 없는 환경변수 템플릿
└── requirements.txt
```

## 14. 로컬 실행

```bash
docker compose up -d postgres airflow-init airflow-webserver airflow-scheduler airflow-dag-processor
docker compose --profile streaming up -d --remove-orphans
```

Data Contract 테스트를 직접 재현하려면:
```bash
pytest tests/test_data_contract.py -v
```

실제 라이브 API 모드로 전환하려면:
```bash
docker compose exec airflow-scheduler airflow variables set seoulbikepulse_live_mode true
```

## 15. Lessons Learned

- Self-Healing 설계에 논리적 결함이 있었다 — API가 과거 조회를 지원하지 않는데 재호출로 값을 지어내던 것을 Raw Replay 기반으로 재설계했다.
- 인프라 트렌드는 계속 확인해야 한다 — KRaft로 바꿨다고 자동으로 "Kafka 4.x"가 되는 게 아니라는 걸 뒤늦게 발견하고 바로잡았다.
- **"이전 리뷰의 문제를 고쳤다"와 "그 문제 클래스 전체를 해결했다"는 다르다.** Kafka의 중복 방지를 고쳤더니 반대로 alert 유실 가능성이 생겼고, Data Contract의 "unknown" 차단을 고쳤더니 "10.5"/"nan" 구멍이 남아있었다. 검증은 한 번에 끝나지 않고, 고칠수록 더 깊은 layer의 failure semantics를 보게 된다.
- 존재하지 않는 근거를 문서에 남겨두면 안 된다.
- 검증 레이어를 하나 더 추가하는 것 자체가 새로운 종류의 버그(레이어 간 충돌)를 만들 수 있다.
- "append-only"처럼 정확하지 않은 용어를 습관적으로 쓰면, 코드를 실제로 열어보는 사람에게 신뢰를 잃는다. 정확한 이름(idempotent overwrite)으로 정직하게 재정의하는 것이 낫다.

## 16. Future Improvements / 솔직한 한계

- 지표가 Postgres 테이블에 쌓이기만 할 뿐, 알림(Slack 등)으로 연결되지는 않는다.
- Production 환경(AWS/GCP + IaC)으로 확장할 경우의 아키텍처는 아직 설계만 있고 구현하지 않았다.
- 영구 결측(Unrecoverable Gap)으로 기록된 시간대는 어떤 방법으로도 실제 값을 복구할 수 없다는 것이 이 API의 구조적 한계임을 명확히 인지하고 있다.
- Kafka consumer는 완전한 exactly-once(메시지 자체를 통째로 놓치는 극단적 경우)까지는 보장하지 못한다. `(station_id, polled_at)` 단위 처리 이력 테이블이 추가로 필요하다.
- raw 데이터는 진짜 append-only 불변 저장소가 아니라 idempotent overwrite 방식이다. 완전한 이력 보존이 필요하면 run_id별 별도 경로 저장 구조로 확장해야 한다.
- freshness_check는 "그 시간이 존재하는가"만 확인하고, "몇 건이 들어왔는가"(완전성)는 확인하지 않는다. 예상 대여소 수 대비 실제 수신 건수를 비교하는 completeness validation이 아직 없다.
- Spark를 도입하지 않기로 한 "단일 머신 메모리 초과 시점" 임계치는 실측 벤치마크를 수행하지 않았다.

## 17. Production Architecture (확장 설계)

지금까지의 모든 구현은 **로컬 Docker Compose 환경**을 기준으로 한다.

```text
현재 (Local / Docker Compose)
Seoul Bike API → Data Contract → Kafka(단일 브로커, KRaft) → PostgreSQL(단일 인스턴스)
→ dbt(staging→core/quarantine→mart) → Airflow(LocalExecutor)

확장 시 (예: AWS 기준)
Seoul Bike API → Data Contract(Lambda/ECS) → Amazon MSK(다중 브로커) → S3(Raw)
→ Amazon RDS/Aurora(Multi-AZ) → dbt → Amazon MWAA → CloudWatch + SNS
IaC: Terraform
```

이 프로젝트의 데이터 규모(대여소 약 300개소, 시간당 스냅샷 1회)는 로컬 PostgreSQL 하나로 충분히 처리 가능하다. "필요할 때 이렇게 확장할 수 있다"는 설계 역량을 문서로 남기고, 실제 구현은 데이터 규모나 트래픽이 그 필요성을 증명할 때로 미룬다.

## 18. 예상 면접 질문

[`docs/interview_questions.md`](docs/interview_questions.md) 참고. 두 차례 리뷰가 실제로 던진 질문들을 그대로 포함하고 있다.