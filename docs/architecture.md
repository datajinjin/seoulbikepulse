# SeoulBikePulse 아키텍처

## 전체 구조

```mermaid
flowchart TB
    subgraph Batch["Batch — 시간대별 이용률 통계 (정확성 우선)"]
        A[서울시 따릉이 API<br/>매시 정각 폴링] --> B[Raw Layer<br/>Postgres raw.station_snapshots]
        M[대여소 마스터 API<br/>별도 소스] --> MB[raw.station_master]
        B --> C[Airflow DAG<br/>seoulbikepulse_batch]
        MB --> C
        C --> D[dbt: staging<br/>중복제거 + 검증]
        D --> E1[core.core_snapshots]
        D --> E2[quarantine.quarantine_snapshots]
        E1 --> F[dbt: mart<br/>fact_station_hourly / dim_station(SCD2) / dim_date]
    end

    subgraph Monitor["Self-Healing — 결측 자동 감지/복구"]
        FM[seoulbikepulse_freshness_monitor<br/>매시 30분] --> FC[freshness_check.py<br/>결측 구간 탐지]
        FC -->|결측 발견| AR[auto_recover.py<br/>재수집→재적재→dbt→검증]
        AR --> B
    end

    subgraph NRT["Near-real-time — 재고 고갈 탐지 (속도 우선)"]
        H[따릉이 API<br/>1분 폴링] --> I[Kafka station-snapshots topic]
        I --> J[Stockout Consumer<br/>연속 3회 자전거 0대 탐지]
        J --> K[ops.realtime_alerts]
    end

    C -.dbt test 실패시 중단.-> FAIL[Fail Fast]
```

## "Near-real-time"이지 "Streaming"이 아닌 이유

이 API는 이벤트가 발생할 때 알림을 보내주는 push 방식이 아니다. 클라이언트가 능동적으로 물어봐야만(pull) 현재 상태를 알 수 있다. 따라서:

- Kafka에 데이터를 흘려보내긴 하지만, 그 데이터의 생성 방식 자체가 "1분마다 전체 스냅샷을 다시 가져와서 발행"하는 micro-batch에 가깝다.
- 진짜 이벤트 스트리밍이라면 "자전거가 반납/대여될 때마다" 이벤트가 발생해야 하는데, 이 API는 그런 이벤트 단위 데이터를 제공하지 않는다.
- 그래서 이 프로젝트는 정확히 **"Near-real-time polling pipeline"**이라고 부른다. Kafka를 쓰는 이유도 "실시간이니까"가 아니라, 폴링 결과를 소비하는 시스템(현재는 재고 고갈 탐지, 향후 다른 컨슈머가 추가될 수 있음)을 생산자와 분리해 결합도를 낮추기 위함이다.

## Self-Healing 파이프라인 상세 흐름

1. `seoulbikepulse_batch` DAG가 매시 정각 실행되며 정상적으로 데이터를 쌓는다.
2. 그런데 API 장애, 네트워크 오류 등으로 특정 시간대의 `collect_snapshot` task가 실패하거나 아예 실행되지 못하는 경우가 생긴다.
3. `seoulbikepulse_freshness_monitor` DAG가 매시 30분마다 별도로 실행되어, `freshness_check.py`로 그날 관측 범위(min~max 시간) 안에서 비어있는 시간대를 찾는다.
4. 결측이 발견되면(`freshness_check.py`가 exit code 1 반환 → Airflow에서 task 실패로 기록됨) `trigger_rule="all_failed"`로 설정된 `auto_recover` task가 자동으로 실행된다.
5. `auto_recover.py`가 결측된 모든 시간대에 대해 수집→적재→dbt 재계산→dbt test까지 자동으로 재실행하고, 마지막으로 다시 한번 결측이 없는지 재검증한다.

이 흐름 전체를 실제로 3시간 결측 시나리오로 재현해서 검증했다 (README 1번 항목 참고).

## SCD2가 실시간 재고가 아니라 마스터 메타데이터를 대상으로 하는 이유

| | 실시간 재고 (bikeList API) | 마스터 메타데이터 (station master) |
|---|---|---|
| 변경 빈도 | 매 순간 (거의 항상 다름) | 드묾 (인프라 변경 시에만) |
| 성격 | 관측값(fact) | 차원 속성(dimension) |
| SCD2 적용 시 문제 | 매 스냅샷마다 새 버전이 생겨 사실상 의미 없음 | 과거 시점의 "그 당시 정원/관할"을 정확히 복원 가능 |

이 구분을 명확히 한 것 자체가 "SCD2를 쓰기 위해 억지로 시나리오를 만든 것"이라는 지적에 대한 답변이다.
