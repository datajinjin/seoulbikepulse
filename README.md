# SeoulBikePulse

**서울시 공공자전거(따릉이) 외부 실시간 데이터를 안정적으로 수집하고, 데이터 품질·중복·누락·장애를 처리하면서 Batch 및 Near-real-time 파이프라인을 자동 복구까지 운영하는 데이터 플랫폼**

> 이 프로젝트의 핵심은 "불완전한 외부 데이터 소스를 신뢰 가능한 데이터 플랫폼으로 만드는 것"입니다. 공공 API 특유의 결측, 스키마 변화, 값의 이상을 실제로 재현하고, 그때마다 설계를 검증·수정한 과정 자체를 기록으로 남겼습니다.

---

## 0. 이 프로젝트가 왜 흔한 "공공 API 프로젝트"와 다른가

다른 데이터 엔지니어(LLM 기반 리뷰 포함)의 냉정한 피드백을 네 차례 받아 실제로 코드를 뜯어고쳤습니다. 이 과정 자체가 이 프로젝트의 일부입니다.

**1차 리뷰 (아키텍처/버전 관련)**

| 지적 | 무엇을 고쳤는가 |
|---|---|
| "1분 폴링+Kafka는 진짜 Streaming이 아니다" | 용어를 "Near-real-time polling pipeline"으로 정정 |
| "SCD2가 억지스럽다" | SCD2 대상을 실시간 재고가 아니라 대여소 마스터 메타데이터로 교체 |
| "Kafka 4.0부터 ZooKeeper가 제거됐다" | KRaft 모드로 전환 |
| "confluentinc/cp-kafka:7.6.0은 실제로 Kafka 3.6이다" | `apache/kafka:4.3.1` 공식 이미지로 재전환, E2E 재검증 |
| "Airflow 2.9.3은 구버전이다" | Airflow 3.3.1로 마이그레이션, 9개 이슈 해결 |
| "Batch DAG가 --live 없이 항상 fixture만 수집한다" | Airflow Variable(`seoulbikepulse_live_mode`)로 실제 전환 가능하게 구현 |
| "freshness_check가 관측 범위 밖 결측을 못 잡는다" | expected_hours 기반으로 재설계 |
| "Data Contract가 'unknown' 등 파싱 불가능한 값을 통과시킨다" | numeric-string 검증 추가 |
| "Kafka consumer 상태가 메모리에만 있고 alert 중복 방지가 무의미하다" | `ops.stockout_state` 테이블로 영속화 |
| "ADDITIVE_CHANGE가 로그로만 남는다" | `ops.contract_violations`에 영속 기록 |
| "CI의 --exit-zero로 lint gate가 무의미하다" | 실제 25건 lint 오류 수정 후 제거 |

**2차 리뷰 (더 깊은 failure semantics)**

| 지적 | 무엇을 고쳤는가 |
|---|---|
| "rackTotCnt='10.5'/'nan'/'inf'도 통과해 downstream ::int 캐스팅이 깨질 수 있다" | 필드를 dbt 캐스팅 대상별로 세분화하고 유한성 검사 추가 |
| "Kafka consumer의 state+alert가 별도 트랜잭션이라 alert가 영원히 유실될 수 있다" | 하나의 트랜잭션으로 원자화, count>=threshold로 완화 |
| "live 모드+catchup 시 데이터를 위조할 위험이 있다" | observed_at/scheduled_for 분리, LiveCatchupNotAllowedError로 차단 |
| "raw가 append-only라고 주장하지만 실제로는 덮어쓰기" | "idempotent overwrite"로 정확히 재정의 |
| "docs 구버전 설명, FAB provider 불필요한 의존성" | 전부 재작성, FAB provider 실제로 제거 검증 |

**3차 리뷰 (crash semantics 실증, completeness, timezone)**

| 지적 | 무엇을 고쳤는가 |
|---|---|
| "Kafka consumer의 트랜잭션 원자화를 실제로 재현해 증명한 적이 없다" | `tests/test_kafka_consumer_failure.py` 작성 — 정상/crash/재처리/중복방지 4가지를 실제 psycopg 예외로 강제 재현 |
| "freshness_check가 '존재'만 보고 '완전성'은 안 본다" | list_total_count 기반 completeness 검증 추가, 4개 회귀 테스트 |
| "psql -f init.sql에 ON_ERROR_STOP이 없다" | ON_ERROR_STOP=1 추가 + CI에 sl_user role 생성 스텝 추가 |
| "scheduled_for의 UTC 기준이 실제 DAG 실행으로 검증된 적 없다" | `airflow tasks render`로 실제 확인, freshness_check의 timezone 불일치(9시간 오차) 버그 발견 및 수정 |

**4차 리뷰 (탐지 이후 처리 누락, silent bad data)**

| 지적 | 무엇을 고쳤는가 |
|---|---|
| **"completeness 검증이 partial을 탐지해도, auto_recover.py가 그 결과를 전혀 조회하지 않아 recoverable/unrecoverable이 둘 다 비어있으면 '결측 없음'으로 잘못 판정하고 조용히 종료할 수 있다"** | **`auto_recover.py`가 partial도 명시적으로 확인해 `ops.data_gaps`에 `reason='partial_snapshot'`으로 기록하도록 수정. 2개 회귀 테스트로 재현 검증** |
| **"좌표가 숫자로 파싱만 되면(예: 999999) Contract를 통과시켜, 현실적으로 불가능한 좌표가 core까지 조용히 흘러갈 수 있다(silent bad data)"** | **위도/경도에 현실적 범위(-90~90, -180~180) 검증 추가. "0"(신규 개설 대여소의 미배정 표현, quarantine이 담당)은 예외로 계속 허용. 3개 회귀 테스트로 검증** |
| "Kafka crash 테스트가 함수 레벨 mock이지, 진짜 consumer 프로세스 kill이 아니다" | 이 구분을 정확히 문서화 — "트랜잭션 레벨 원자성"은 실증했고, "프로세스 kill + offset 재전달" 전체 흐름은 미검증이라고 명시 |

## 1. 가장 강조하고 싶은 부분: 결측 구간 자동 감지 + 자동 복구 (Self-Healing)

이 API는 과거 시점 데이터를 조회하는 기능을 제공하지 않는다. 따라서 자동 복구는 세 가지로 명확히 구분해서 동작한다:

- **재생(Replay) 가능한 결측**: raw 원본(JSONL)이 이미 디스크에 존재하지만 Postgres 적재 단계에서만 실패한 경우 — 원본을 그대로 재적재해 복구한다. **API를 다시 호출하지 않는다.**
- **영구 결측(Unrecoverable Gap)**: raw 원본 자체가 존재하지 않는 경우 — 값을 지어내지 않고 `ops.data_gaps`에 기록한다.
- **Partial Snapshot (불완전 수신)**: raw 원본은 있지만 API가 보고한 전체 건수 대비 실제 수신 건수가 크게 부족한 경우 — raw replay로는 고칠 수 없으므로(원본 자체가 이미 불완전), `ops.data_gaps`에 별도 사유로 기록한다.

시나리오 1: 재생 가능한 결측
[freshness_check] 2026-09-16: 재생 가능한 결측 -> [10] (raw 원본 존재, 재적재로 복구)
[auto_recover] 2026-09-16: recoverable 1건 재생 완료
[freshness_check] 2026-09-16: 결측 없음 ← 재검증 통과

시나리오 2: 하루 전체 결측
[freshness_check] 2026-09-10: 영구 결측 -> [0, 1, 2, ..., 23] (raw 원본 없음, 복구 불가)

시나리오 3: Partial Snapshot
[auto_recover] 2026-09-21 8시: partial snapshot (실제 50건 / API 보고 301건, 비율 16.6%)
-> raw 원본 자체가 불완전해 재생으로 고칠 수 없음, ops.data_gaps에 기록


### Completeness 검증

초기 버전은 "그 시간대에 raw 데이터가 존재하는가"만 확인했다. 지금은 API가 스스로 보고하는 `list_total_count`를 raw 데이터와 DB에 함께 저장하고, 실제 수신 건수와 비교해 90% 미만이면 `partial`로 별도 분류한다.

**0건 스냅샷과 partial의 구분**: 그 시간대에 raw row가 한 건도 없으면(0건), 이건 completeness(부분 수신) 문제가 아니라 "이 시간대 snapshot이 사실상 존재하지 않는다"는 의미로 보고 missing(재생 가능/영구 결측) 경로로 분류한다. Partial completeness 검증은 최소 1건 이상 수신된 스냅샷에만 적용된다. 0건을 partial로 재분류하지 않은 이유는, missing과 partial의 의미 경계를 흐리지 않기 위함이다 — 0건은 "존재 자체가 불확실한 것", partial은 "존재는 확인됐지만 불완전한 것"으로 구분된다.

### partial 탐지 이후 처리 (4차 수정으로 발견한 구멍)

completeness 검증(freshness_check.py)을 추가하면서, 이를 소비하는 `auto_recover.py`를 함께 고치지 않는 실수가 있었다. 초기 버전은 `gaps["partial"]`을 전혀 조회하지 않아, `recoverable`/`unrecoverable`이 둘 다 비어있으면 partial이 있어도 "결측 없음"으로 잘못 판정하고 조용히 종료했다. 지금은 partial도 명시적으로 확인해 `ops.data_gaps`에 `reason='partial_snapshot'`으로 기록한다 — "탐지했으면 최소한 정직하게 기록해야 한다"는 이 프로젝트의 핵심 원칙을 partial에도 동일하게 적용한 것이다.

**핵심**: 이 시스템은 "복구했다"고 거짓으로 claim하지 않는다.

## 2. Project Overview

서울시 공공자전거 실시간 대여소 API를 매시 폴링해 이용률 통계를 산출하고(Batch), 1분 단위로 더 자주 폴링해 "자전거가 없는 대여소"를 즉시 탐지합니다(Near-real-time).

## 3. Architecture

```text
                Seoul Bike API
                      │
                      ▼
              Data Contract (Pydantic, 필드별 세분화 + 현실 범위 검증)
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
 (idempotent   Stockout Consumer (연속 3회+ 탐지, 트랜잭션 원자성 실증) → 실시간 알림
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
결측/불완전 자동 감지 → auto_recover 자동 트리거(recoverable/unrecoverable/partial 전부 처리)
     │
     ▼
ops.pipeline_metrics (실제 태스크 상태 기반 Observability)
```

**Kafka는 Apache Kafka 4.3.1 공식 이미지, KRaft(ZooKeeper-free) 모드로 구성했다.**

**라이브/테스트 모드**: `seoulbikepulse_batch` DAG는 기본적으로 fixture 기반 시뮬레이션으로 동작한다. Airflow Variable `seoulbikepulse_live_mode`를 `true`로 설정하면 실제 서울시 API를 호출한다.

## 4. 실제 API 정보

- 출처: [서울 열린데이터광장 — 공공자전거 따릉이 실시간 대여정보](https://data.seoul.go.kr/dataList/OA-15493/A/1/datasetView.do)
- **실제 API 키로 라이브 호출까지 검증 완료.** 대여소 2,734개소를 정상적으로 수신했고, 필드명이 실제 응답과 100% 일치함을 확인했다.
- **필드마다 타입이 다르다는 것도 실측으로 확인했다**: 좌표는 JSON 숫자(float)로 오고, `rackTotCnt`/`parkingBikeTotCnt`(::int로 캐스팅)와 `shared`(::numeric으로 캐스팅)는 문자열로 온다.
- **API가 `list_total_count`(전체 대여소 수)도 함께 보고**하며, completeness 검증에 활용한다.

### observed_at / scheduled_for 분리

`--live` 모드에서 Airflow catchup으로 과거 logical_date를 실행하면 데이터를 위조할 위험이 있었다. `observed_at`(실제 호출 시각)과 `scheduled_for`(논리적 시각)를 분리해 기록하고, 둘 사이 간격이 1시간을 넘으면 `LiveCatchupNotAllowedError`로 즉시 차단한다.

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

**추가로 발견한 불필요한 의존성**: Simple Auth Manager로 전환했음에도 `apache-airflow-providers-fab`을 별도로 업그레이드하고 있었다. 실제로 제거해 DAG 인식과 인증이 여전히 정상 작동하는 것을 확인한 뒤 완전히 제거했다.

## 6.5. Timezone 정책 — UTC로 통일

`airflow tasks render`로 실제 확인한 결과, Airflow의 `logical_date`는 `AIRFLOW__CORE__DEFAULT_TIMEZONE: Asia/Seoul` 설정과 무관하게 항상 UTC로 처리된다. 이 설정은 웹 UI 표시에만 영향을 준다.

--logical-date 2026-09-01T08:00:00+09:00 (KST 9월 1일 오전 8시)로 트리거
↓ airflow tasks render 결과
--date 2026-08-31 --hour 23 (UTC 8월 31일 23시)로 렌더링됨


이 발견 자체는 데이터 위조나 로직 오류로 이어지지 않았다 — `observed_at`/`scheduled_for` 비교는 둘 다 UTC라 안전했다. 다만 `freshness_check.py`의 `compute_expected_hours`가 "지금"을 KST로 계산하고 있어서, UTC 기준인 `batch_dt`/`batch_hour`와 비교할 때 날짜 경계 부근에서 최대 9시간의 판정 오차가 생길 수 있는 실제 버그를 발견했다. **이 프로젝트의 모든 시각은 UTC를 기준으로 한다.**

## 7. dbt 1.8.7 → 1.9.4 업그레이드

Airflow 3.x가 최신 `apache-airflow-providers-fab`을 요구하면서 protobuf 버전이 연쇄적으로 올라갔고, dbt 1.8.7과 충돌했다. 1.9.4로 올려 해결했다.

## 8. Observability — 실제 파이프라인 상태를 정확히 반영하도록 재설계

`monitoring/metrics_recorder.py`가 ingested/quarantine 건수·비율, freshness 상태, 처리 시간을 `ops.pipeline_metrics`에 자동 기록한다.

**초기 버전의 3가지 문제와 수정:**
- `processing_latency_sec`가 전체 파이프라인 시간이 아니라 자체 SQL 쿼리 시간만 측정 → DAG가 실제 소요 시간을 명시적으로 전달.
- `status`가 항상 성공으로 찍힘 → `TaskInstance`를 직접 조회해 실제 상태 전달, `status=failed`가 정확히 기록되는 것을 확인.
- `recovery_attempted`가 복구 성공 시 항상 `False`로 남음 → DAG가 넘긴 값을 그대로 저장.

## 9. Data Contract — 외부 API 스키마 변경으로부터 downstream 보호

**목적**: 서울시 API의 스키마가 예상과 다르게 들어왔을 때, 잘못된 데이터가 downstream으로 퍼지는 것을 ingestion 단계에서 차단한다.

### 왜 dbt quarantine과 다른 레이어가 필요한가

| 레이어 | 검증 대상 | 위반 시 |
|---|---|---|
| **Data Contract** | 필수 필드 존재, 타입 일치, downstream 캐스팅 안전성, **현실적 값 범위** | `ops.contract_violations`에 기록, downstream 전파 차단 |
| **Business Rule** (dbt quarantine) | 값의 타당성 (거치율 초과, 음수 재고, 좌표 0) | `quarantine.quarantine_snapshots`에 격리 |

### numeric-string 검증 필드별 세분화

`rackTotCnt`/`parkingBikeTotCnt`(`::int` 대상)와 `shared`(`::numeric` 대상)를 downstream 캐스팅 기준으로 나누고, `nan`/`inf` 유한성 검사를 추가했다.

### 좌표 현실 범위 검증 (4차 수정)

숫자로 파싱만 되면 통과시키는 방식에는 구멍이 있었다 — 위도 `999999`, 경도 `-999999` 같은 값도 `float()`로는 정상 파싱되어 Contract를 통과하고, dbt quarantine의 `missing_coordinates`는 "0이거나 없는 경우"만 체크하므로 이런 값은 어디서도 걸리지 않고 `core.core_snapshots`까지 조용히 흘러갈 수 있었다(silent bad data). 위도(-90~90)/경도(-180~180)에 현실적 범위 검증을 추가하되, `"0"`(신규 개설 대여소의 미배정 표현, 실제 API에서 관측되는 알려진 케이스)은 예외로 계속 허용해 quarantine의 `missing_coordinates`가 담당하도록 했다.

stationLatitude=999999: BLOCKED (범위 초과)
stationLatitude="0": PASS (미배정 표현, quarantine이 담당)


### 테스트 — 14개 시나리오 자동 검증

`tests/test_data_contract.py`가 CI에서 매번 실행된다 (정상/필수필드누락/타입불일치/새필드/null/배치격리/정수불가/nan/inf/소수허용/좌표nan/위도범위초과/경도범위초과/미배정좌표허용).

## 10. Kafka Consumer — 상태 영속화, Idempotent Alert, Crash Semantics

초기 버전은 `consecutive_zero` 카운트가 메모리에만 있어 재시작하면 사라졌고, UNIQUE 제약이 `detected_at=now()`라 사실상 무의미했다. `ops.stockout_state` 테이블 영속화 + "연속 구간 시작 시각"을 유니크 키로 고정해 해결했다.

### Transaction 원자성

state update와 alert insert를 **하나의 트랜잭션**으로 묶고, `count == threshold`를 `count >= threshold`로 완화했다.

### Crash semantics를 자동 테스트로 증명 — 검증 범위의 정확한 경계

`tests/test_kafka_consumer_failure.py`가 실제 psycopg 예외로 강제 재현하며 검증하는 것:

- **정상 케이스**: threshold 도달 시 state+alert가 함께 커밋된다.
- **크래시 시뮬레이션**: alert insert 도중 예외가 발생하면, 이미 실행된 state update도 함께 롤백된다.
- **크래시 후 재처리(replay)**: count가 정확히 이어지고 중복 alert가 생기지 않는다.
- **중복 streak**: 같은 streak_started_at으로 여러 번 시도해도 UNIQUE 제약이 실제로 중복을 막는다.

**이 테스트들이 실제로 증명하는 것은 정확히 "트랜잭션 레벨의 원자성"이다** — state update와 alert insert가 하나의 DB 트랜잭션으로 묶여 있어, 그 사이에 실패가 발생해도 부분 반영이 남지 않는다는 것을 검증했다. 다만 **"consumer 프로세스 자체가 죽고, Kafka가 offset을 재전달하는 전체 흐름"**은 아직 실제 프로세스 kill로 재현한 적이 없다 — 검증 난이도 대비 가치를 판단해 Future Improvements로 남겨두었다. 이 두 검증 범위를 구분하지 않고 "완전히 검증했다"고 서술하지 않는다.

## 11. 실제로 실행하고 검증한 것 (Evidence)

| 검증 항목 | 결과 |
|---|---|
| Idempotent load | 재적재해도 건수 동일 |
| dbt run/test | 전부 성공 |
| Self-Healing (하루 전체 결측 + partial snapshot + partial 후속 처리) | 재생 가능/영구 결측/하루 전체 결측/불완전 스냅샷/**partial의 ops.data_gaps 기록**까지 실제 재현 및 검증 |
| 실제 API 키 라이브 호출 | 2,734개 대여소 실제 수신, 필드명·타입 100% 검증 |
| live 모드 + catchup 위조 방지 | LiveCatchupNotAllowedError 실제 발생 확인 |
| Kafka 4.3.1(KRaft) E2E + Idempotent alert + **트랜잭션 레벨 crash 원자성** | producer→Kafka→consumer→Postgres 알림, 재실행/crash/재처리 전부 검증 (프로세스 kill E2E는 미검증, 명시함) |
| Airflow 3.3.1 마이그레이션 (10개 이슈 + FAB provider 제거) | 3개 DAG 전부 실제 태스크 실행 검증 |
| Observability (실제 status/duration 반영) | status=failed 정확히 기록되는 것까지 확인 |
| Data Contract (필드별 numeric-string + 현실 범위 검증) | 14개 시나리오 실전 검증 |
| Completeness 검증 (partial snapshot 탐지 및 후속 처리) | 실제 재현, auto_recover의 partial 기록까지 확인 |
| Timezone 정책 (UTC 통일) | 9시간 오차 버그 발견 및 수정 |
| CI lint gate + ON_ERROR_STOP | 실제 lint 오류 전부 수정, DDL 실패 감지 가능하도록 sl_user role 생성 스텝 추가 |
| pytest | **29개** 전부 PASS |
| GitHub Actions CI | Success 확인 |

## 12. Tech Stack

Python, PostgreSQL, **Airflow 3.3.1**, **dbt-core 1.9.4**, **Apache Kafka 4.3.1 (공식 이미지, KRaft mode)**, **Pydantic (Data Contract)**, Docker, GitHub Actions.

Spark는 의도적으로 넣지 않았습니다 — 이유는 [`docs/tradeoffs.md`](docs/tradeoffs.md) 참고.

## 13. Repository Structure

```text
seoulbikepulse/
├── ingestion/
│   ├── data_contract.py        # 필드별 세분화 + 현실 범위 검증
│   ├── collect_snapshot.py     # observed_at/scheduled_for, completeness 기록
│   └── seoul_bike_client.py    # list_total_count 반환
├── airflow/dags/
├── dbt/seoulbikepulse/models/{staging,core,marts}/
├── kafka/
│   ├── producer.py
│   └── consumer_stockout_detection.py  # 상태 영속화 + 트랜잭션 원자화
├── data_quality/
│   ├── freshness_check.py      # expected_hours + completeness, UTC 통일
│   └── auto_recover.py         # recoverable/unrecoverable/partial 전부 처리
├── monitoring/
├── tests/
│   ├── test_data_contract.py         # 14개 시나리오
│   ├── test_ingestion.py             # 5개 시나리오
│   ├── test_kafka_consumer_failure.py  # 4개 crash semantics 시나리오
│   ├── test_freshness_check.py       # 4개 completeness 시나리오
│   └── test_auto_recover.py          # 2개 partial 후속 처리 시나리오
├── docs/
├── docker/
├── .github/workflows/
├── docker-compose.yml
├── Makefile
├── pyproject.toml
├── .env.example
└── requirements.txt
```

## 14. 로컬 실행

```bash
docker compose up -d postgres airflow-init airflow-webserver airflow-scheduler airflow-dag-processor
docker compose --profile streaming up -d --remove-orphans
```

전체 테스트 실행:
```bash
TEST_DSN="host=localhost dbname=seoulbikepulse user=sl_user password=sl_pass" pytest tests/ -v
```

## 15. Lessons Learned

- Self-Healing 설계에 논리적 결함이 있었다 — API가 과거 조회를 지원하지 않는데 재호출로 값을 지어내던 것을 Raw Replay 기반으로 재설계했다.
- **"이전 리뷰의 문제를 고쳤다"와 "그 문제 클래스 전체를 해결했다"는 다르다.** Kafka의 트랜잭션을 원자화했다고 안전하다고 주장했지만, 실제로 crash를 재현해 증명한 적은 없었다 — 이번에 그 증명을 실제 테스트로 만들었다. 그런데 그 테스트가 증명하는 범위(트랜잭션 원자성)와 증명하지 못하는 범위(프로세스 kill + offset 재전달)를 구분해서 서술하는 것도 별개의 정확성 문제였다.
- **탐지(detection)와 후속 처리(handling)는 별개의 구현이다.** completeness 검증을 freshness_check.py에 추가했지만, 그 결과를 소비하는 auto_recover.py를 함께 고치지 않아 "탐지는 되는데 아무도 안 보는" 구멍이 생겼다. 새 기능을 추가할 때는 그 결과를 소비하는 모든 지점을 같이 점검해야 한다.
- **"타입이 맞다"와 "값이 현실적이다"는 다른 검증이다.** 좌표가 숫자로 파싱된다고 유효한 좌표는 아니다. Contract가 "구조"만 보고 "의미"를 안 보면, silent bad data가 통과하는 구멍이 생긴다.
- 로컬 개발 환경의 타임존 설정이 실제 스케줄러 내부 동작과 다를 수 있다는 것을, 실제로 DAG를 트리거하고 렌더링 결과를 확인하기 전까지는 몰랐다.
- 존재하지 않는 근거를 문서에 남겨두면 안 된다.

## 16. Future Improvements / 솔직한 한계

- 지표가 Postgres 테이블에 쌓이기만 할 뿐, 알림(Slack 등)으로 연결되지는 않는다.
- Production 환경(AWS/GCP + IaC)으로 확장할 경우의 아키텍처는 아직 설계만 있고 구현하지 않았다.
- 영구 결측으로 기록된 시간대는 어떤 방법으로도 실제 값을 복구할 수 없다.
- **Kafka consumer의 crash 테스트는 트랜잭션 레벨 원자성만 검증했다.** 실제 consumer 프로세스를 강제 종료하고 Kafka가 offset을 재전달하는 전체 흐름(진짜 exactly-once 검증)은 아직 하지 않았다.
- raw 데이터는 진짜 append-only 불변 저장소가 아니라 idempotent overwrite 방식이다.
- completeness 검증의 90% 임계치는 임의의 기준값이며, 실제 운영에서는 API의 정상 변동폭을 고려해 조정이 필요하다.
- dbt 모델의 grain uniqueness, SCD2 기간 overlap, current row uniqueness에 대한 명시적 dbt 테스트는 아직 추가하지 않았다.
- Spark를 도입하지 않기로 한 임계치는 실측 벤치마크를 수행하지 않았다.

## 17. Production Architecture (확장 설계)

```text
현재 (Local / Docker Compose)
Seoul Bike API → Data Contract → Kafka(단일 브로커, KRaft) → PostgreSQL(단일 인스턴스)
→ dbt(staging→core/quarantine→mart) → Airflow(LocalExecutor)

확장 시 (예: AWS 기준)
Seoul Bike API → Data Contract(Lambda/ECS) → Amazon MSK(다중 브로커) → S3(Raw)
→ Amazon RDS/Aurora(Multi-AZ) → dbt → Amazon MWAA → CloudWatch + SNS
IaC: Terraform
```

이 프로젝트의 데이터 규모는 로컬 PostgreSQL 하나로 충분히 처리 가능하다. "필요할 때 이렇게 확장할 수 있다"는 설계 역량을 문서로 남기고, 실제 구현은 필요성이 증명될 때로 미룬다.

## 18. 예상 면접 질문

[`docs/interview_questions.md`](docs/interview_questions.md) 참고. 네 차례 리뷰가 실제로 던진 질문들을 그대로 포함하고 있다.