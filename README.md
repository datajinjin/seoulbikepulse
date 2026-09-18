# SeoulBikePulse

**서울시 공공자전거(따릉이) 외부 실시간 데이터를 안정적으로 수집하고, 데이터 품질·중복·누락·장애를 처리하면서 Batch 및 Near-real-time 파이프라인을 자동 복구까지 운영하는 데이터 플랫폼**

> StreamLedger(가상 배달 정산 데이터)와 동일한 설계 원칙을 실제 공공 API로 재구현한 프로젝트입니다. 따릉이는 데이터 소스일 뿐이고, 이 프로젝트의 핵심은 "불완전한 외부 데이터 소스를 신뢰 가능한 데이터 플랫폼으로 만드는 것"입니다.

---

## 0. 이 프로젝트가 왜 흔한 "공공 API 프로젝트"와 다른가

다른 데이터 엔지니어(LLM 기반 리뷰 포함)의 냉정한 피드백을 여러 차례 받아 실제로 코드를 뜯어고쳤습니다. 이 과정 자체가 이 프로젝트의 일부입니다.

| 지적 | 무엇을 고쳤는가 |
|---|---|
| "1분 폴링+Kafka는 진짜 Streaming이 아니다" | 용어를 "Near-real-time polling pipeline"으로 정정 |
| "SCD2가 억지스럽다" | SCD2 대상을 실시간 재고가 아니라 대여소 마스터 메타데이터로 교체 |
| "장애 대응이 약하다" | Self-Healing 파이프라인 구현 |
| "Self-Healing이 과거 값을 지어내는 논리적 결함이 있다" | Raw Replay + 영구 결측 명시 기록으로 재설계 |
| "Kafka 4.0부터 ZooKeeper가 제거됐다" | KRaft(ZooKeeper-free) 모드로 전환 |
| "confluentinc/cp-kafka:7.6.0은 실제로 Kafka 3.6이다" | **`apache/kafka:4.3.1` 공식 이미지로 재전환, 진짜 최신 메이저 버전으로 E2E 재검증** |
| "Airflow 2.9.3은 구버전이다" | Airflow 3.3.1로 마이그레이션, 9개 이슈 해결 |
| "Observability가 CLI 리포트 수준이다" | `ops.pipeline_metrics` 자동 기록 구조로 확장 |
| "외부 API 스키마가 바뀌면 downstream까지 영향을 준다" | **Data Contract 레이어 신설. Pydantic 기반 구조 검증을 ingestion 경계에 적용, breaking/additive change를 구분해 처리** |

## 1. 가장 강조하고 싶은 부분: 결측 구간 자동 감지 + 자동 복구 (Self-Healing)

이 API는 과거 시점 데이터를 조회하는 기능을 제공하지 않는다. 따라서 자동 복구는 두 가지로 명확히 구분해서 동작한다:

- **재생(Replay) 가능한 결측**: raw 원본(JSONL)이 이미 디스크에 존재하지만 Postgres 적재 단계에서만 실패한 경우 — 원본을 그대로 재적재해 복구한다.
- **영구 결측(Unrecoverable Gap)**: raw 원본 자체가 존재하지 않는 경우 — 값을 지어내지 않고, `ops.data_gaps` 테이블에 명시적으로 기록한다.

시나리오 1: 재생 가능한 결측
[freshness_check] 2026-09-16: 재생 가능한 결측 -> [10] (raw 원본 존재, 재적재로 복구)
[auto_recover] 2026-09-16: recoverable 1건 재생 완료, unrecoverable 0건 영구 결측으로 기록됨
[freshness_check] 2026-09-16: 결측 없음 ← 재검증 통과

시나리오 2: 영구 결측
[freshness_check] 2026-09-16: 영구 결측 -> [12, 13, 14] (raw 원본 없음, 복구 불가)
[auto_recover] 2026-09-16: recoverable 0건 재생 완료, unrecoverable 3건 영구 결측으로 기록됨


**핵심**: 이 시스템은 "복구했다"고 거짓으로 claim하지 않는다.

## 2. Project Overview

서울시 공공자전거 실시간 대여소 API를 매시 폴링해 이용률 통계를 산출하고(Batch), 1분 단위로 더 자주 폴링해 "자전거가 없는 대여소"를 즉시 탐지합니다(Near-real-time).

## 3. Architecture

```text
                Seoul Bike API
                      │
                      ▼
              Data Contract (Pydantic)
                      │
          ┌───────────┼───────────┐
          │           │           │
        VALID     ADDITIVE     BREAKING
          │        CHANGE       CHANGE
          │           │           │
          ▼           ▼           ▼
       Continue   WARN+Continue  ops.
          │                  contract_violations
          │                       │
     ┌────┴────┐                  X (downstream 차단)
     ▼         ▼
   Batch      Kafka
     │       (KRaft, Apache Kafka 4.3.1)
     ▼            │
    raw            ▼
     │        Stockout Consumer (연속 3회 탐지) → 실시간 알림
     ▼
    dbt
     │
 ┌───┴────────────┐
 ▼                ▼
core          quarantine
(값은 맞으나   (business-rule
 통과)          violation)
     │
     ▼
seoulbikepulse_freshness_monitor (매시 30분)
결측 자동 감지(재생가능/영구 구분) → auto_recover 자동 트리거
     │
     ▼
ops.pipeline_metrics (Observability)
```

**"Streaming"이 아니라 "Near-real-time polling"이라고 부르는 이유**: 이 API는 push 방식 이벤트를 제공하지 않는다.

**Kafka는 Apache Kafka 4.3.1 공식 이미지, KRaft(ZooKeeper-free) 모드로 구성했다.** 처음에는 `confluentinc/cp-kafka:7.6.0` 이미지로 KRaft를 구성했으나, 이 이미지가 실제로는 Apache Kafka 3.6 기반이라는 것을 확인하고 `apache/kafka:4.3.1` 공식 이미지로 재전환했다. Confluent Platform 전용 기능(Schema Registry, ksqlDB 등)을 쓰지 않으므로, Confluent 배포판 대신 Apache 공식 이미지를 쓰는 것이 더 적합하다고 판단했다.

## 4. 실제 API 정보

- 출처: [서울 열린데이터광장 — 공공자전거 따릉이 실시간 대여정보](https://data.seoul.go.kr/dataList/OA-15493/A/1/datasetView.do)
- **실제 API 키로 라이브 호출까지 검증 완료.** 대여소 2,734개소를 정상적으로 수신했고, 필드명이 실제 응답과 100% 일치함을 확인했다.
- **필드마다 타입이 다르다는 것도 실측으로 확인했다**: 좌표(`stationLatitude/Longitude`)만 JSON 숫자(float)로 오고, 나머지 수치형 필드(`rackTotCnt`, `parkingBikeTotCnt`, `shared`)는 전부 문자열로 온다. 상세는 `docs/api_spec.md` 참고.

## 5. 데이터 모델 — SCD2

`dim_station`은 실시간 재고가 아니라 대여소 마스터 메타데이터를 기준으로 SCD2를 적용합니다.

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

## 7. dbt 1.8.7 → 1.9.4 업그레이드

Airflow 3.x가 최신 `apache-airflow-providers-fab`을 요구하면서 protobuf 버전이 연쇄적으로 올라갔고, dbt 1.8.7과 충돌해 리포팅 단계 에러가 발생했다. 1.9.4로 올려 해결, `dbt run`/`dbt test` 완전 무결점 실행을 확인했다.

## 8. Observability — 파이프라인 실행 지표 자동 기록

`monitoring/metrics_recorder.py`가 `seoulbikepulse_batch`(시간 단위)와 `seoulbikepulse_freshness_monitor`(일 단위, `trigger_rule="all_done"`으로 항상 실행) 양쪽에 연결되어, ingested/quarantine 건수·비율, freshness 상태, 처리 지연을 `ops.pipeline_metrics`에 자동 기록한다.

id | dag_id | batch_dt | rows_ingested | rows_quarantined | quarantine_rate | status
3 | seoulbikepulse_batch | 2026-09-01 | 296| 4 | 0.0133 | success
5 | seoulbikepulse_freshness_monitor | 2026-08-31 | 0| 0 | 0.0000 | success


## 9. Data Contract — 외부 API 스키마 변경으로부터 downstream 보호

**목적**: 서울시 API의 스키마가 예상과 다르게 들어왔을 때, 잘못된 데이터가 Kafka/dbt/PostgreSQL downstream으로 퍼지는 것을 ingestion 단계에서 차단한다.

### 왜 dbt quarantine과 다른 레이어가 필요한가

이 프로젝트는 검증을 두 층으로 명확히 분리한다:

| 레이어 | 검증 대상 | 예시 | 위반 시 |
|---|---|---|---|
| **Data Contract** (`ingestion/data_contract.py`) | 필수 필드 존재, 타입 일치 ("구조를 믿을 수 있는가") | `stationId` 누락, `rackTotCnt`에 숫자가 옴 | `ops.contract_violations`에 기록, downstream 전파 차단 |
| **Business Rule** (dbt `quarantine.quarantine_snapshots`) | 값의 타당성 ("구조는 맞는데 값이 이상한가") | 거치율 초과, 음수 재고, 좌표 0 | `quarantine.quarantine_snapshots`에 격리 |

### 정책: Breaking Change는 차단, Additive Change는 통과

- **필수 필드 누락 / null / 타입 불일치 → BREAKING_CHANGE**: downstream 전파 차단, `ops.contract_violations`에 기록
- **계약에 없던 새 필드 추가 → ADDITIVE_CHANGE**: 하위 호환 변경으로 간주해 통과시키되, 관측 가능하도록 로그로 남김

API가 필드 하나만 추가해도 파이프라인 전체가 멈추는 것은 과도하게 예민한 설계라고 판단했다. Backward-compatible한 변경(추가)과 Breaking Change(필수 정보 손실)를 구분하는 것이 더 현실적이다.

### 실전에서 실제로 발견한 사례

Pydantic 모델을 처음 좌표 필드를 `float`로만 선언했을 때, 실제 fixture 데이터에서 좌표가 결측된 대여소(`stationLatitude: "0"`, 문자열)가 TYPE_MISMATCH로 오탐지되는 것을 발견했다. 이는 `docs/api_spec.md`에 이미 "값의 타당성 문제"(quarantine 레이어의 몫)로 분류해둔 케이스였다. 좌표 필드를 `float | str` 유니온으로 재정의해 이 레이어 충돌을 해결했다:

ST-41 (좌표 "0", 신규 개설 대여소로 좌표 미배정)
↓
Data Contract: 통과 (float 또는 str 표현 둘 다 유효한 계약)
↓
dbt quarantine: failure_reason = 'missing_coordinates' 로 정확히 격리


이 사례는 Data Contract와 Business Rule Quarantine이 서로 침범하지 않고 각자의 책임 범위에서만 동작한다는 것을 실제로 증명한다.

### 공용 모듈 — Batch와 Kafka 양쪽이 같은 계약을 공유

`ingestion/data_contract.py` 하나를 `collect_snapshot.py`(Batch)와 `kafka/producer.py`(Near-real-time) 양쪽이 공유한다. 두 경로가 각자 다른 검증 규칙을 갖게 되면 시간이 지나며 서로 달라지는 "contract drift"가 발생하기 때문이다.

### 실제 실행 결과

[data_contract] 1건 계약 위반 발견 (전체 301건 중) -> downstream 전파 차단, ops.contract_violations에 기록

violation_type | field_name | error_message
TYPE_MISMATCH | stationLatitude | Input should be a valid number


### 테스트 — 6개 시나리오 자동 검증

`tests/test_data_contract.py`가 GitHub Actions CI에서 매번 실행된다:

| # | 시나리오 | 기대 결과 |
|---|---|---|
| 1 | 정상 payload | PASS |
| 2 | 필수 필드 누락 | REJECT (MISSING_FIELD) |
| 3 | 타입 불일치 | REJECT (TYPE_MISMATCH) |
| 4 | 예상 못한 새 필드 | WARN + PASS (ADDITIVE_CHANGE) |
| 5 | null 값 (필드는 있으나 값이 null) | REJECT (NULL_VALUE, missing과 구분) |
| 6 | 배치 내 위반 레코드 격리 | 정상 레코드는 영향받지 않고 개별 분리 |

6 passed in 0.47s


## 10. 실제로 실행하고 검증한 것 (Evidence)

| 검증 항목 | 결과 |
|---|---|
| Idempotent load | 재적재해도 건수 동일 |
| dbt run/test | 전부 성공, 부가 에러 없음 |
| Self-Healing (재생 가능/영구 결측 구분) | 두 시나리오 모두 실제 재현 및 검증 |
| 실제 API 키 라이브 호출 | 2,734개 대여소 실제 수신, 필드명·타입 100% 검증 |
| Kafka 4.3.1(KRaft) E2E | producer→Kafka→consumer→Postgres 알림까지 확인 |
| Airflow 3.3.1 마이그레이션 (9개 이슈) | 3개 DAG 전부 실제 태스크 실행 검증 |
| Observability (pipeline_metrics) | batch/freshness_monitor 양쪽 실제 지표 기록 확인 |
| **Data Contract (6개 시나리오)** | **breaking/additive 구분 실제 검증, 실전 오탐지 발견 및 수정** |
| pytest | 10개 전부 PASS |

## 11. Tech Stack

Python, PostgreSQL, **Airflow 3.3.1**, **dbt-core 1.9.4**, **Apache Kafka 4.3.1 (공식 이미지, KRaft mode)**, **Pydantic (Data Contract)**, Docker, GitHub Actions.

Spark는 의도적으로 넣지 않았습니다 — 이유는 [`docs/tradeoffs.md`](docs/tradeoffs.md) 참고.

## 12. Repository Structure

```text
seoulbikepulse/
├── ingestion/
│   ├── data_contract.py        # Pydantic 기반 Data Contract (Batch/Kafka 공용)
│   └── collect_snapshot.py
├── airflow/dags/
├── dbt/seoulbikepulse/models/{staging,core,marts}/
├── kafka/
│   └── producer.py             # data_contract.py 공유
├── data_quality/
├── monitoring/
│   └── metrics_recorder.py
├── tests/
│   └── test_data_contract.py   # 6개 시나리오, CI에서 자동 실행
├── docs/
├── docker/
├── .github/workflows/          # Data Contract 검증 스텝 포함
├── docker-compose.yml
├── Makefile
└── requirements.txt
```

## 13. 로컬 실행

```bash
docker compose up -d postgres airflow-init airflow-webserver airflow-scheduler airflow-dag-processor
docker compose --profile streaming up -d --remove-orphans
```

Data Contract 테스트를 직접 재현하려면:
```bash
pytest tests/test_data_contract.py -v
```

## 14. Lessons Learned

- Self-Healing 설계에 논리적 결함이 있었다 — API가 과거 조회를 지원하지 않는데 재호출로 값을 지어내던 것을 Raw Replay 기반으로 재설계했다.
- 인프라 트렌드는 계속 확인해야 한다 — KRaft로 바꿨다고 자동으로 "Kafka 4.x"가 되는 게 아니라는 걸 뒤늦게 발견하고 바로잡았다.
- **Data Contract를 만들면서, 검증 레이어를 하나 더 추가하는 것 자체가 새로운 종류의 버그(레이어 간 충돌)를 만들 수 있다는 것을 체감했다.** 좌표 타입 이슈가 정확히 그 사례였고, "이 위반이 정말 Contract의 몫인가, 아니면 원래 있던 Quarantine의 몫인가"를 매번 따져야 했다.
- 메이저 버전 마이그레이션은 한 번에 여러 층위에서 문제가 겹쳐서 나타난다.

## 15. Future Improvements / 솔직한 한계

- 지표가 Postgres 테이블에 쌓이기만 할 뿐, 알림(Slack 등)으로 연결되지는 않는다.
- Production 환경(AWS/GCP + IaC)으로 확장할 경우의 아키텍처는 아직 설계만 있고 구현하지 않았다.
- 영구 결측(Unrecoverable Gap)으로 기록된 시간대는 어떤 방법으로도 실제 값을 복구할 수 없다는 것이 이 API의 구조적 한계임을 명확히 인지하고 있다.


## 16. Production Architecture (확장 설계)

지금까지의 모든 구현은 **로컬 Docker Compose 환경**을 기준으로 한다. 만약 이 프로젝트가 실제 운영 규모로 커진다면, 아래와 같은 구조로 확장하는 것을 고려한다 (구현 여부와 무관하게, 확장 지점을 명확히 인지하고 있다는 것을 보여주기 위한 설계안이다).

```text
현재 (Local / Docker Compose)
┌─────────────────────────────────────────┐
│  Seoul Bike API                          │
│       ↓                                  │
│  Data Contract (Pydantic)                │
│       ↓                                  │
│  Kafka (단일 브로커, KRaft)              │
│       ↓                                  │
│  PostgreSQL (단일 인스턴스)              │
│       ↓                                  │
│  dbt (staging → core/quarantine → mart)  │
│       ↓                                  │
│  Airflow (LocalExecutor, 단일 스케줄러)  │
└─────────────────────────────────────────┘

확장 시 (예: AWS 기준)
┌─────────────────────────────────────────┐
│  Seoul Bike API                          │
│       ↓                                  │
│  Data Contract (Pydantic, Lambda 또는     │
│  ECS Task로 격리 배포)                    │
│       ↓                                  │
│  Amazon MSK (Managed Kafka, 다중 브로커)  │
│       ↓                                  │
│  S3 (Raw immutable 저장, 현재 auto_recover│
│  가 "raw replay" 전제로 설계된 부분과     │
│  자연스럽게 연결됨)                       │
│       ↓                                  │
│  Amazon RDS/Aurora PostgreSQL             │
│  (Multi-AZ, Read Replica)                 │
│       ↓                                  │
│  dbt (동일 모델, 프로덕션 profiles.yml)   │
│       ↓                                  │
│  Amazon MWAA (Managed Airflow,            │
│  CeleryExecutor/KubernetesExecutor)       │
│       ↓                                  │
│  CloudWatch + SNS (Observability →        │
│  ops.pipeline_metrics의 quarantine_rate가 │
│  임계치를 넘으면 알림)                    │
└─────────────────────────────────────────┘

IaC: Terraform으로 위 인프라 전체를 코드화 (VPC, MSK, RDS, MWAA 모듈화)
```

### 왜 지금 이렇게 만들지 않았는가

이 프로젝트의 데이터 규모(대여소 약 300개소, 시간당 스냅샷 1회)는 로컬 PostgreSQL 하나로 충분히 처리 가능하다. AWS 인프라를 지금 단계에서 실제로 구축하면:
- 실습 목적이 "인프라 구축 자체"로 옮겨가 버리고
- 비용이 발생하며
- "왜 이 규모에 Multi-AZ RDS가 필요한가?"라는 방어하기 어려운 질문을 스스로 만들게 된다

따라서 **"필요할 때 이렇게 확장할 수 있다"는 설계 역량을 문서로 남기고, 실제 구현은 데이터 규모나 트래픽이 실제로 그 필요성을 증명할 때로 미룬다.** 이건 Spark를 의도적으로 배제한 것(`docs/tradeoffs.md`)과 같은 원칙이다.

### 이 프로젝트의 현재 구현이 확장을 이미 고려하고 있는 지점

- `data_gaps`/`auto_recover.py`가 "Raw Replay" 개념으로 설계되어 있어, Raw를 S3 같은 불변 저장소로 옮기는 확장과 자연스럽게 맞물린다.
- `ops.pipeline_metrics`가 이미 quarantine_rate를 계산해두고 있어, CloudWatch Alarm 같은 threshold 기반 알림으로 연결하기 쉬운 형태다.
- Kafka를 KRaft 단일 브로커로 구성해뒀지만, `KAFKA_CONTROLLER_QUORUM_VOTERS`에 브로커를 추가하는 것만으로 다중 브로커 구성으로 확장 가능한 구조다.


## 17. 예상 면접 질문

[`docs/interview_questions.md`](docs/interview_questions.md) 참고.