# SeoulBikePulse

**서울시 공공자전거(따릉이) 외부 실시간 데이터를 안정적으로 수집하고, 데이터 품질·중복·누락·장애를 처리하면서 Batch 및 Near-real-time 파이프라인을 자동 복구까지 운영하는 데이터 플랫폼**

> 이 프로젝트의 핵심은 "불완전한 외부 데이터 소스를 신뢰 가능한 데이터 플랫폼으로 만드는 것"입니다. 공공 API 특유의 결측, 스키마 변화, 값의 이상을 실제로 재현하고, 그때마다 설계를 검증·수정한 과정 자체를 기록으로 남겼습니다.

---

## 0. 이 프로젝트가 왜 흔한 "공공 API 프로젝트"와 다른가

다른 데이터 엔지니어(LLM 기반 리뷰 포함)의 냉정한 피드백을 여러 차례 받아 실제로 코드를 뜯어고쳤습니다. 이 과정 자체가 이 프로젝트의 일부입니다. 특히 두 번째 라운드 리뷰에서는 "README만 보면 90점대지만, 실제 코드를 따라가면 점수가 내려간다"는 지적을 받았고, 지적된 8가지를 전부 실제로 재현하며 고쳤습니다.

| 지적 | 무엇을 고쳤는가 |
|---|---|
| "1분 폴링+Kafka는 진짜 Streaming이 아니다" | 용어를 "Near-real-time polling pipeline"으로 정정 |
| "SCD2가 억지스럽다" | SCD2 대상을 실시간 재고가 아니라 대여소 마스터 메타데이터로 교체 |
| "Kafka 4.0부터 ZooKeeper가 제거됐다" | KRaft 모드로 전환 |
| "confluentinc/cp-kafka:7.6.0은 실제로 Kafka 3.6이다" | `apache/kafka:4.3.1` 공식 이미지로 재전환, E2E 재검증 |
| "Airflow 2.9.3은 구버전이다" | Airflow 3.3.1로 마이그레이션, 9개 이슈 해결 |
| **"Batch DAG가 --live 없이 항상 fixture만 수집하는데 README는 실제 폴링이라 주장한다"** | **Airflow Variable(`seoulbikepulse_live_mode`)로 실제 전환 가능하게 구현, 두 모드 다 실제로 재현해 검증** |
| **"freshness_check가 관측된 시간 범위 안만 검사해 최신 결측/전체 결측을 못 잡는다"** | **"지금 기준 있어야 하는 시간대(expected_hours)"를 먼저 계산하고 차집합하는 방식으로 재설계, 하루 전체 0건 케이스도 정확히 결측으로 판정하도록 재현 검증** |
| **"Data Contract가 rackTotCnt에 'unknown' 같은 값도 통과시켜 downstream이 깨질 수 있다"** | **numeric-string 검증 추가 (파싱 가능한 값만 통과), 실제 fixture에서 quarantine과의 경계 재조정까지 검증** |
| **"Kafka consumer의 연속 카운트가 메모리에만 있고, UNIQUE 제약이 detected_at=now()라 무의미하다"** | **`ops.stockout_state` 테이블로 상태 영속화, 연속 구간 시작 시각을 유니크 키로 사용해 재실행해도 중복 alert 없음을 실제로 검증** |
| **"Observability의 status가 항상 success로 찍히고 latency가 실제 파이프라인 시간이 아니다"** | **DAG가 각 태스크의 실제 상태를 조회해 status를 전달, 실제 실패 케이스에서 status=failed가 정확히 찍히는 것까지 검증** |
| **"ADDITIVE_CHANGE가 print()로만 남아 로그가 사라지면 이력도 사라진다"** | **`ops.contract_violations`에 영속 기록하도록 변경** |
| **"CI의 ruff check가 --exit-zero라 lint 실패해도 통과하고, 테스트가 중복 실행된다"** | **실제 lint 오류 25건을 전부 수정하고 --exit-zero 제거, 중복 스텝 삭제** |
| "문서(README/tradeoffs/interview_questions) 간 서술이 서로 어긋난다" | 실제로 대조하며 전체 재정리 |

## 1. 가장 강조하고 싶은 부분: 결측 구간 자동 감지 + 자동 복구 (Self-Healing)

이 API는 과거 시점 데이터를 조회하는 기능을 제공하지 않는다. 따라서 자동 복구는 두 가지로 명확히 구분해서 동작한다:

- **재생(Replay) 가능한 결측**: raw 원본(JSONL)이 이미 디스크에 존재하지만 Postgres 적재 단계에서만 실패한 경우 — 원본을 그대로 재적재해 복구한다.
- **영구 결측(Unrecoverable Gap)**: raw 원본 자체가 존재하지 않는 경우 — 값을 지어내지 않고, `ops.data_gaps` 테이블에 명시적으로 기록한다.

**결측 판정 기준(2차 수정)**: 초기 버전은 "관측된 시간(min~max)" 범위 안에서만 결측을 찾았다. 이 방식은 두 가지 구멍이 있었다 — (1) 하루 전체가 실패해 관측값이 0건이면 검사 범위 자체가 없어 "결측 없음"과 구분되지 않았고, (2) 관측된 범위 "안"만 보므로 가장 최근 시간대가 통째로 빠지면 발견할 수 없었다. 지금은 "지금 시각 기준으로 이미 지나갔어야 하는 시간대(expected_hours)"를 먼저 계산하고 실제 관측치와 차집합한다. 이 방식으로 하루 전체가 비어 있는 케이스를 실제로 재현해, 24시간 전부가 정확히 결측으로 잡히는 것을 확인했다.

시나리오 1: 재생 가능한 결측
[freshness_check] 2026-09-16: 재생 가능한 결측 -> [10] (raw 원본 존재, 재적재로 복구)
[auto_recover] 2026-09-16: recoverable 1건 재생 완료, unrecoverable 0건 영구 결측으로 기록됨
[freshness_check] 2026-09-16: 결측 없음 ← 재검증 통과

시나리오 2: 하루 전체 결측 (2차 수정 후 재검증)
[freshness_check] 2026-09-10: 영구 결측 -> [0, 1, 2, ..., 23] (raw 원본 없음, 복구 불가)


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
          │        (영속 기록)  contract_violations
          │                       │
     ┌────┴────┐                  X (downstream 차단)
     ▼         ▼
   Batch      Kafka
     │       (KRaft, Apache Kafka 4.3.1)
     ▼            │
    raw            ▼
     │        Stockout Consumer (연속 3회 탐지, 상태 DB 영속화) → 실시간 알림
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

**Kafka는 Apache Kafka 4.3.1 공식 이미지, KRaft(ZooKeeper-free) 모드로 구성했다.** 처음에는 `confluentinc/cp-kafka:7.6.0` 이미지로 KRaft를 구성했으나, 이 이미지가 실제로는 Apache Kafka 3.6 기반이라는 것을 확인하고 `apache/kafka:4.3.1` 공식 이미지로 재전환했다.

**라이브/테스트 모드**: `seoulbikepulse_batch` DAG는 기본적으로 fixture 기반 시뮬레이션으로 동작한다(재현 가능한 테스트를 위한 의도적 선택). Airflow Variable `seoulbikepulse_live_mode`를 `true`로 설정하면 실제 서울시 API를 호출하도록 전환되며, 이 전환 자체와 실제 라이브 호출 성공을 직접 재현해 확인했다.

## 4. 실제 API 정보

- 출처: [서울 열린데이터광장 — 공공자전거 따릉이 실시간 대여정보](https://data.seoul.go.kr/dataList/OA-15493/A/1/datasetView.do)
- **실제 API 키로 라이브 호출까지 검증 완료.** 대여소 2,734개소를 정상적으로 수신했고, 필드명이 실제 응답과 100% 일치함을 확인했다. (fixture는 이 실제 응답 구조를 그대로 재현하되, 대여소 수는 검증용으로 301개소로 축소했다.)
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
| 10 | `dag_run.get_task_instance()` 미지원 (Task SDK) | Airflow 3.x Task SDK의 dag_run은 read-only 모델이라 이 메서드 자체가 없음 | `TaskInstance` ORM 세션으로 직접 조회하는 `@task` 콜백으로 전환 |

## 7. dbt 1.8.7 → 1.9.4 업그레이드

Airflow 3.x가 최신 `apache-airflow-providers-fab`을 요구하면서 protobuf 버전이 연쇄적으로 올라갔고, dbt 1.8.7과 충돌해 리포팅 단계 에러가 발생했다. 1.9.4로 올려 해결, `dbt run`/`dbt test` 완전 무결점 실행을 확인했다.

## 8. Observability — 실제 파이프라인 상태를 정확히 반영하도록 재설계

`monitoring/metrics_recorder.py`가 `seoulbikepulse_batch`(시간 단위)와 `seoulbikepulse_freshness_monitor`(일 단위) 양쪽에 연결되어, ingested/quarantine 건수·비율, freshness 상태, 처리 시간을 `ops.pipeline_metrics`에 자동 기록한다.

**초기 버전의 3가지 문제와 수정:**
- `processing_latency_sec`가 전체 파이프라인 시간이 아니라 이 스크립트 자신의 SQL count 쿼리 시간(수 초 이내)만 측정했다 → DAG가 실제 collect~record_metrics 소요 시간을 계산해 `--pipeline-duration-sec`로 명시적으로 전달하도록 변경.
- `status`가 CLI 기본값(`"success"`)에 의존해 파이프라인이 실패해도 항상 성공으로 찍혔다 → `--status`를 필수 인자로 바꾸고, DAG가 `TaskInstance`를 직접 조회해 실제 태스크 상태를 전달. 실제로 태스크를 실패시켜 `status=failed`가 정확히 기록되는 것을 확인했다.
- `recovery_attempted`가 복구 성공 시 `is_gap=False`와 결합되어 항상 `False`로 남았다 → DAG가 넘긴 값을 그대로 저장하도록 변경.

dag_id | batch_dt | status | processing_latency_sec | recovery_attempted
seoulbikepulse_batch | 2026-08-31 | failed | 802.36 | f


## 9. Data Contract — 외부 API 스키마 변경으로부터 downstream 보호

**목적**: 서울시 API의 스키마가 예상과 다르게 들어왔을 때, 잘못된 데이터가 Kafka/dbt/PostgreSQL downstream으로 퍼지는 것을 ingestion 단계에서 차단한다.

### 왜 dbt quarantine과 다른 레이어가 필요한가

| 레이어 | 검증 대상 | 예시 | 위반 시 |
|---|---|---|---|
| **Data Contract** (`ingestion/data_contract.py`) | 필수 필드 존재, 타입 일치, 값이 숫자로 파싱 가능한지 ("구조를 믿을 수 있는가") | `stationId` 누락, `rackTotCnt`에 `"unknown"` | `ops.contract_violations`에 기록, downstream 전파 차단 |
| **Business Rule** (dbt `quarantine.quarantine_snapshots`) | 값의 타당성 ("구조는 맞는데 값이 이상한가") | 거치율 초과, 음수 재고, 좌표 0 | `quarantine.quarantine_snapshots`에 격리 |

### numeric-string 검증 강화 (2차 수정)

초기 버전은 `rackTotCnt`, `parkingBikeTotCnt`, `shared`를 단순히 `str`로만 선언해, `"unknown"`, `"abc"` 같은 파싱 불가능한 값도 VALID로 통과시켰다. 이 필드들은 `stg_snapshots.sql`에서 `::int`, `::numeric`으로 캐스팅되므로, 이런 값이 들어오면 quarantine으로 격리되는 게 아니라 dbt 모델 전체가 SQL 에러로 실패할 수 있었다. `field_validator`로 "숫자로 파싱 가능한 문자열인지" 추가 검증해 이 구멍을 막았다:

정상 케이스: PASS
rackTotCnt="five": BLOCKED (NON_NUMERIC_STRING)
좌표="hello": BLOCKED (NON_NUMERIC_STRING)
좌표="0" (미배정): PASS
rackTotCnt="10.5": PASS
rackTotCnt="-3": PASS


이 강화 과정에서, 빈 문자열(`rackTotCnt=""`)이 Contract에서 새로 차단되면서 기존 quarantine의 `missing_or_zero_rack_total` 사유를 가로채는 것을 발견했다. 빈 문자열은 API가 실제로 보내는 알려진 케이스(값 없음)이므로, Contract는 이를 통과시키고 quarantine이 계속 담당하도록 재조정했다. 이 경험은 검증 레이어를 하나 더 추가하는 것 자체가 레이어 간 충돌이라는 새로운 종류의 버그를 만들 수 있다는 것을 보여준다.

### ADDITIVE_CHANGE도 영속 기록

초기 버전은 계약에 없던 새 필드 발견 시 `print()`로만 남겨, 컨테이너 로그가 사라지면 이력도 함께 사라졌다. 지금은 `ops.contract_violations`에 `violation_type='ADDITIVE_CHANGE'`로 영속 기록한다.

### 공용 모듈 — Batch와 Kafka 양쪽이 같은 계약을 공유

`ingestion/data_contract.py` 하나를 `collect_snapshot.py`(Batch)와 `kafka/producer.py`(Near-real-time) 양쪽이 공유한다.

### 테스트 — 6개 시나리오 자동 검증

`tests/test_data_contract.py`가 GitHub Actions CI에서 매번 실행된다:

| # | 시나리오 | 기대 결과 |
|---|---|---|
| 1 | 정상 payload | PASS |
| 2 | 필수 필드 누락 | REJECT (MISSING_FIELD) |
| 3 | 타입 불일치 | REJECT (TYPE_MISMATCH) |
| 4 | 예상 못한 새 필드 | WARN + PASS (ADDITIVE_CHANGE) |
| 5 | null 값 | REJECT (NULL_VALUE, missing과 구분) |
| 6 | 배치 내 위반 레코드 격리 | 정상 레코드는 영향받지 않고 개별 분리 |

## 10. Kafka Consumer — 상태 영속화와 Idempotent Alert

초기 버전은 두 가지 결함이 있었다:
1. `consecutive_zero` 연속 카운트가 Python 프로세스 메모리에만 있어, consumer가 재시작되면 카운트가 사라졌다.
2. `ops.realtime_alerts`의 `UNIQUE (alert_type, station_id, detected_at)`가 `detected_at=now()`로 매번 다른 값이 들어가, 사실상 중복 방지 역할을 하지 못했다.

지금은 연속 카운트와 "연속 구간이 시작된 시각"을 `ops.stockout_state` 테이블에 저장해 재시작에도 살아남고, alert의 유니크 키를 `now()`가 아니라 "연속 구간의 시작 시각"으로 고정했다. 같은 메시지를 재처리해도(재시작 포함) `ON CONFLICT DO NOTHING`이 실제로 중복을 막는 것을, producer를 두 번 실행해 station당 alert 건수가 항상 1로 유지되는 것으로 검증했다.

## 11. 실제로 실행하고 검증한 것 (Evidence)

| 검증 항목 | 결과 |
|---|---|
| Idempotent load | 재적재해도 건수 동일 |
| dbt run/test | 전부 성공, 부가 에러 없음 |
| Self-Healing (하루 전체 결측 포함) | 재생 가능/영구 결측/하루 전체 결측 시나리오 모두 실제 재현 및 검증 |
| 실제 API 키 라이브 호출 (수동 + Airflow Variable 전환) | 2,734개 대여소 실제 수신, 필드명·타입 100% 검증 |
| Kafka 4.3.1(KRaft) E2E + Idempotent alert | producer→Kafka→consumer→Postgres 알림, 재실행 시 중복 없음까지 확인 |
| Airflow 3.3.1 마이그레이션 (10개 이슈) | 3개 DAG 전부 실제 태스크 실행 검증 |
| Observability (실제 status/duration 반영) | 실패 케이스에서 status=failed 정확히 기록되는 것까지 확인 |
| Data Contract (numeric-string 검증 포함) | breaking/additive 구분, quarantine 경계 재조정까지 실전 검증 |
| CI lint gate (`--exit-zero` 제거) | 실제 lint 오류 25건 전부 수정, 무결점 통과 |
| pytest | 10개 전부 PASS |

## 12. Tech Stack

Python, PostgreSQL, **Airflow 3.3.1**, **dbt-core 1.9.4**, **Apache Kafka 4.3.1 (공식 이미지, KRaft mode)**, **Pydantic (Data Contract)**, Docker, GitHub Actions.

Spark는 의도적으로 넣지 않았습니다 — 이유는 [`docs/tradeoffs.md`](docs/tradeoffs.md) 참고.

## 13. Repository Structure

```text
seoulbikepulse/
├── ingestion/
│   ├── data_contract.py        # Pydantic 기반 Data Contract (Batch/Kafka 공용)
│   └── collect_snapshot.py
├── airflow/dags/
├── dbt/seoulbikepulse/models/{staging,core,marts}/
├── kafka/
│   ├── producer.py             # data_contract.py 공유
│   └── consumer_stockout_detection.py  # 상태 DB 영속화
├── data_quality/
├── monitoring/
│   └── metrics_recorder.py
├── tests/
│   └── test_data_contract.py   # 6개 시나리오, CI에서 자동 실행
├── docs/
├── docker/
├── .github/workflows/
├── docker-compose.yml
├── Makefile
├── pyproject.toml               # ruff lint 설정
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
- **README가 말하는 수준과 실제 코드 사이의 틈은, 코드를 직접 실행해보지 않고는 스스로 발견하기 어렵다.** 두 번째 라운드 리뷰가 지적한 8가지(freshness 판정 로직, Data Contract 구멍, Kafka idempotency, Observability의 항상-success 문제 등)는 전부 "말로는 그럴듯한데 실제로 재현하면 깨지는" 케이스였다. 이후로는 어떤 기능도 "설계했다"와 "실제로 재현해서 증명했다"를 구분해서 문서화했다.
- 존재하지 않는 근거를 문서에 남겨두면 안 된다 — 이전 문서에 실제로 하지 않은 벤치마크를 근거로 인용한 문장이 있었고, 이를 발견해 실제로 계산 가능한 근거로 교체했다.
- 검증 레이어를 하나 더 추가하는 것 자체가 새로운 종류의 버그(레이어 간 충돌)를 만들 수 있다.

## 16. Future Improvements / 솔직한 한계

- 지표가 Postgres 테이블에 쌓이기만 할 뿐, 알림(Slack 등)으로 연결되지는 않는다.
- Production 환경(AWS/GCP + IaC)으로 확장할 경우의 아키텍처는 아직 설계만 있고 구현하지 않았다.
- 영구 결측(Unrecoverable Gap)으로 기록된 시간대는 어떤 방법으로도 실제 값을 복구할 수 없다는 것이 이 API의 구조적 한계임을 명확히 인지하고 있다.
- Spark를 도입하지 않기로 한 "단일 머신 메모리 초과 시점" 임계치는 이 프로젝트에서 실측 벤치마크를 수행하지 않았다 — 계산상의 추정일 뿐이다.

## 17. Production Architecture (확장 설계)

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
│  S3 (Raw immutable 저장)                  │
│       ↓                                  │
│  Amazon RDS/Aurora PostgreSQL             │
│  (Multi-AZ, Read Replica)                 │
│       ↓                                  │
│  dbt (동일 모델, 프로덕션 profiles.yml)   │
│       ↓                                  │
│  Amazon MWAA (Managed Airflow)            │
│       ↓                                  │
│  CloudWatch + SNS (Observability)         │
└─────────────────────────────────────────┘

IaC: Terraform으로 위 인프라 전체를 코드화
```

### 왜 지금 이렇게 만들지 않았는가

이 프로젝트의 데이터 규모(대여소 약 300개소, 시간당 스냅샷 1회)는 로컬 PostgreSQL 하나로 충분히 처리 가능하다. AWS 인프라를 지금 단계에서 실제로 구축하면 실습 목적이 "인프라 구축 자체"로 옮겨가 버리고, "왜 이 규모에 Multi-AZ RDS가 필요한가?"라는 방어하기 어려운 질문을 스스로 만들게 된다. 따라서 "필요할 때 이렇게 확장할 수 있다"는 설계 역량을 문서로 남기고, 실제 구현은 데이터 규모나 트래픽이 실제로 그 필요성을 증명할 때로 미룬다.

## 18. 예상 면접 질문

[`docs/interview_questions.md`](docs/interview_questions.md) 참고.