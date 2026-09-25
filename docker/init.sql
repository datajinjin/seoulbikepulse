CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS staging;
CREATE SCHEMA IF NOT EXISTS core;
CREATE SCHEMA IF NOT EXISTS mart;
CREATE SCHEMA IF NOT EXISTS quarantine;
CREATE SCHEMA IF NOT EXISTS ops;

-- 원본 대여소 스냅샷. 파티션(batch_dt, batch_hour) 단위로 재적재(delete-then-insert)한다 —
-- append-only가 아니라 "idempotent overwrite" 방식이다 (같은 파티션을 몇 번 재적재해도
-- 항상 동일한 최종 상태가 되는 것이 목표이지, 과거 이력을 전부 보존하는 것이 목표가 아니다).
-- 실제 raw 원본 파일(JSONL)도 같은 이유로 같은 경로를 덮어쓴다. 완전한 append-only 불변
-- 저장소(예: run_id별 별도 경로 보존)는 이 프로젝트의 범위를 넘어서는 확장 지점으로 남겨둔다
-- (docs/tradeoffs.md 참고). 기본키를 두지 않고 (station_id, batch_dt, batch_hour, polled_at)로
-- 식별한다 — 페이지네이션 중복이 그대로 들어올 수 있기 때문이다.
CREATE TABLE IF NOT EXISTS raw.station_snapshots (
    station_id          TEXT,
    station_name        TEXT,
    station_latitude    TEXT,     -- API가 문자열로 내려주므로 원본 타입 그대로 보존 (staging에서 캐스팅)
    station_longitude   TEXT,
    rack_total_cnt      TEXT,
    parking_bike_cnt    TEXT,
    shared_ratio        TEXT,
    polled_at           TIMESTAMPTZ,   -- Airflow가 의도한 논리적 배치 시각(scheduled_for)
    observed_at         TIMESTAMPTZ,   -- API를 실제로 호출한 현재 시각 (live 모드에서만 polled_at과 다를 수 있음)
    list_total_count    INTEGER,       -- API가 스스로 보고하는 전체 대여소 수 (partial snapshot 완전성 검증용)
    batch_dt            DATE NOT NULL,
    batch_hour          INTEGER NOT NULL,
    loaded_at           TIMESTAMPTZ DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_raw_snap_batch ON raw.station_snapshots(batch_dt, batch_hour);
CREATE INDEX IF NOT EXISTS idx_raw_snap_station ON raw.station_snapshots(station_id);

CREATE TABLE IF NOT EXISTS ops.pipeline_runs (
    run_id          SERIAL PRIMARY KEY,
    dag_id          TEXT,
    execution_date  DATE,
    execution_hour  INTEGER,
    task            TEXT,
    status          TEXT,
    rows_processed  INTEGER,
    started_at      TIMESTAMPTZ,
    finished_at     TIMESTAMPTZ,
    detail          TEXT
);

CREATE TABLE IF NOT EXISTS ops.realtime_alerts (
    id SERIAL PRIMARY KEY,
    alert_type TEXT,
    station_id TEXT,
    detail TEXT,
    detected_at TIMESTAMPTZ DEFAULT now(),
    UNIQUE (alert_type, station_id, detected_at)
);

-- 대여소 마스터 정보 (실시간 재고와 분리된 별도 소스 — 정적 속성의 변경 이력)
CREATE TABLE IF NOT EXISTS raw.station_master (
    station_id      TEXT NOT NULL,
    district        TEXT,
    capacity        INTEGER,
    opened_at       DATE,
    closed_at       DATE,
    effective_date  DATE NOT NULL,   -- 이 스냅샷이 언제부터 유효한지 (SCD2의 원천)
    loaded_at       TIMESTAMPTZ DEFAULT now(),
    PRIMARY KEY (station_id, effective_date)
);


-- sl_user(dbt/Airflow가 실제로 접속하는 계정)에게 스키마 사용/생성 권한을 명시적으로 부여한다.
-- 스키마는 postgres 계정으로 생성됐기 때문에, sl_user가 DB 소유자여도
-- 자동으로 다른 계정이 만든 스키마에 접근 권한을 갖지 않는다 (Postgres의 기본 동작).
GRANT USAGE, CREATE ON SCHEMA raw, staging, core, mart, quarantine, ops TO sl_user;

-- 이미 만들어진 테이블(raw, ops)에 대한 권한
GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA raw TO sl_user;
GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA ops TO sl_user;
GRANT ALL PRIVILEGES ON ALL SEQUENCES IN SCHEMA ops TO sl_user;

-- 앞으로 postgres 계정이 이 스키마에 테이블을 추가로 만들 경우에도
-- sl_user가 자동으로 권한을 갖도록 기본 권한을 설정해둔다.
ALTER DEFAULT PRIVILEGES IN SCHEMA raw GRANT ALL ON TABLES TO sl_user;
ALTER DEFAULT PRIVILEGES IN SCHEMA ops GRANT ALL ON TABLES TO sl_user;
ALTER DEFAULT PRIVILEGES IN SCHEMA ops GRANT ALL ON SEQUENCES TO sl_user;

-- 영구 결측 기록 (raw 원본 자체가 없어서 복구 불가능한 시간대)
CREATE TABLE IF NOT EXISTS ops.data_gaps (
    id SERIAL PRIMARY KEY,
    batch_dt DATE NOT NULL,
    batch_hour INTEGER NOT NULL,
    reason TEXT,
    detected_at TIMESTAMPTZ DEFAULT now(),
    UNIQUE (batch_dt, batch_hour)
);

-- 파이프라인 실행 지표 (Observability 강화)
CREATE TABLE IF NOT EXISTS ops.pipeline_metrics (
    id SERIAL PRIMARY KEY,
    dag_id TEXT NOT NULL,
    batch_dt DATE NOT NULL,
    batch_hour INTEGER,
    rows_ingested INTEGER,
    rows_quarantined INTEGER,
    quarantine_rate NUMERIC(5,4),
    freshness_status TEXT,
    processing_latency_sec NUMERIC(10,2),
    recovery_attempted BOOLEAN DEFAULT false,
    status TEXT NOT NULL,
    recorded_at TIMESTAMPTZ DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_pipeline_metrics_dag_dt ON ops.pipeline_metrics(dag_id, batch_dt, batch_hour);
GRANT ALL PRIVILEGES ON ops.pipeline_metrics TO sl_user;
GRANT ALL PRIVILEGES ON ALL SEQUENCES IN SCHEMA ops TO sl_user;


-- Data Contract 위반 기록 (스키마 구조 위반: 필수 필드 누락/null/타입 불일치)
-- 값의 타당성 위반(quarantine.quarantine_snapshots)과는 명확히 구분되는 레이어다.
CREATE TABLE IF NOT EXISTS ops.contract_violations (
    id SERIAL PRIMARY KEY,
    detected_at TIMESTAMPTZ DEFAULT now(),
    source TEXT NOT NULL,
    pipeline TEXT NOT NULL,
    violation_type TEXT NOT NULL,
    field_name TEXT,
    error_message TEXT,
    raw_payload JSONB
);
GRANT ALL PRIVILEGES ON ops.contract_violations TO sl_user;
GRANT ALL PRIVILEGES ON ALL SEQUENCES IN SCHEMA ops TO sl_user;


-- Kafka consumer 재고 고갈 탐지 상태 (consumer 재시작에도 살아남도록 DB에 보존)
-- 이전에는 Python 메모리(defaultdict)에만 있어 재시작하면 카운트가 사라졌다.
CREATE TABLE IF NOT EXISTS ops.stockout_state (
    station_id TEXT PRIMARY KEY,
    consecutive_zero_count INTEGER NOT NULL DEFAULT 0,
    streak_started_at TEXT,
    updated_at TIMESTAMPTZ DEFAULT now()
);
GRANT ALL PRIVILEGES ON ops.stockout_state TO sl_user;