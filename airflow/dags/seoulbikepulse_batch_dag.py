"""
SeoulBikePulse 배치 DAG.

매시 정각 대여소 스냅샷을 수집 → 적재 → dbt 변환/검증 → 대사(reconciliation) → 지표 기록.
StreamLedger의 streamledger_batch DAG와 동일한 패턴(Idempotent, Fail Fast, Retry)을 따른다.
"""
from __future__ import annotations

from datetime import timedelta

import pendulum
from airflow.sdk import dag
from airflow.providers.standard.operators.bash import BashOperator

PROJECT_ROOT = "/opt/seoulbikepulse"
DBT_PROJECT_DIR = f"{PROJECT_ROOT}/dbt/seoulbikepulse"
DSN = "host=postgres dbname=seoulbikepulse user=sl_user password=sl_pass"

default_args = {
    "owner": "data-eng",
    "retries": 3,
    "retry_delay": timedelta(minutes=1),
    "retry_exponential_backoff": True,
}


@dag(
    dag_id="seoulbikepulse_batch",
    schedule="0 * * * *",  # 매시 정각
    start_date=pendulum.datetime(2026, 9, 1, tz="Asia/Seoul"),
    catchup=True,
    max_active_runs=1,
    default_args=default_args,
    tags=["seoulbikepulse", "batch"],
)
def seoulbikepulse_batch():

    # Airflow 3.x부터 execution_date가 완전히 제거되고 logical_date로 대체되었다.
    # (2.x의 execution_date를 그대로 쓰면 'execution_date is undefined' 에러가 난다.)
    # Data Contract 검증(ingestion/data_contract.py)이 API 응답을 받은 직후 적용되며,
    # 위반 발견 시 --dsn을 통해 ops.contract_violations에 기록된다.
    collect = BashOperator(
        task_id="collect_snapshot",
        bash_command=(
            f"python3 {PROJECT_ROOT}/ingestion/collect_snapshot.py "
            "--date {{ ds }} --hour {{ logical_date.hour }} "
            f"--out-dir {PROJECT_ROOT}/data/raw "
            "--api-key {{ var.value.get('seoul_bike_api_key', '') }} "
            f"--dsn \"{DSN}\""
            # --live 플래그는 프로덕션 Variable로 별도 제어 (기본은 fixture 기반 안전 모드)
        ),
    )

    load_raw = BashOperator(
        task_id="load_raw",
        bash_command=(
            f"python3 {PROJECT_ROOT}/ingestion/load_raw.py "
            "--date {{ ds }} --hour {{ logical_date.hour }} "
            f"--raw-dir {PROJECT_ROOT}/data/raw "
            f"--dsn \"{DSN}\""
        ),
    )

    dbt_run = BashOperator(
        task_id="dbt_run",
        bash_command=f"cd {DBT_PROJECT_DIR} && dbt run --select staging core mart",
        env={"DBT_HOST": "postgres", "DBT_USER": "sl_user", "DBT_PASSWORD": "sl_pass", "DBT_DBNAME": "seoulbikepulse"},
        append_env=True,  # env를 통째로 교체하지 않고 기존 PATH 등 환경변수에 '추가'한다 (dbt 명령어를 찾으려면 필수)
    )

    dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command=f"cd {DBT_PROJECT_DIR} && dbt test",
        env={"DBT_HOST": "postgres", "DBT_USER": "sl_user", "DBT_PASSWORD": "sl_pass", "DBT_DBNAME": "seoulbikepulse"},
        append_env=True,
    )

    reconciliation = BashOperator(
        task_id="reconciliation",
        bash_command=(
            f"python3 {PROJECT_ROOT}/data_quality/reconciliation.py "
            "--date {{ ds }} --hour {{ logical_date.hour }} "
            f"--dsn \"{DSN}\""
        ),
    )

    # Observability: 이번 실행의 ingested/quarantined 건수, quarantine 비율,
    # 결측 여부를 core/quarantine/ops.data_gaps 테이블에서 직접 계산해 ops.pipeline_metrics에 기록한다.
    record_metrics = BashOperator(
        task_id="record_metrics",
        bash_command=(
            f"python3 {PROJECT_ROOT}/monitoring/metrics_recorder.py "
            "--dag-id seoulbikepulse_batch "
            "--date {{ ds }} --hour {{ logical_date.hour }} "
            f"--dsn \"{DSN}\""
        ),
    )

    collect >> load_raw >> dbt_run >> dbt_test >> reconciliation >> record_metrics


seoulbikepulse_batch()