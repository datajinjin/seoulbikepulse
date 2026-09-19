"""
SeoulBikePulse 배치 DAG.

매시 정각 대여소 스냅샷을 수집 → 적재 → dbt 변환/검증 → 대사(reconciliation) → 지표 기록.
멱등성(Idempotent, 같은 시간대를 몇 번 재실행해도 결과가 동일), 빠른 실패(Fail Fast,
문제가 생기면 즉시 중단해 잘못된 데이터가 다음 단계로 넘어가지 않게 함), 자동 재시도
(Retry) 세 가지 원칙으로 설계했다.

라이브/테스트 모드 전환: Airflow Variable `seoulbikepulse_live_mode`가 'true'일 때만
실제 서울시 API를 호출하고, 그 외(기본값 'false')에는 fixture 기반 시뮬레이션 데이터를
사용한다.

Observability: record_metrics는 trigger_rule="all_done"으로 설정해, 앞선 태스크 중
하나라도 실패해도 반드시 실행된다. 이전에는 record_metrics 자체가 성공한 것만으로
status="success"(기본값)를 기록해, 파이프라인이 실패해도 항상 성공으로 찍히는 문제가
있었다 — 이제 dag_run의 실제 태스크 상태를 조회해 정확한 status를 전달하고,
파이프라인 시작~종료 실제 소요 시간을 계산해 전달한다.
"""
from __future__ import annotations

from datetime import timedelta

import pendulum
from airflow.sdk import dag, task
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

PIPELINE_TASK_IDS = ["collect_snapshot", "load_raw", "dbt_run", "dbt_test", "reconciliation"]


@dag(
    dag_id="seoulbikepulse_batch",
    schedule="0 * * * *",
    start_date=pendulum.datetime(2026, 9, 1, tz="Asia/Seoul"),
    catchup=True,
    max_active_runs=1,
    default_args=default_args,
    tags=["seoulbikepulse", "batch"],
)
def seoulbikepulse_batch():

    collect = BashOperator(
        task_id="collect_snapshot",
        bash_command=(
            f"python3 {PROJECT_ROOT}/ingestion/collect_snapshot.py "
            "--date {{ ds }} --hour {{ logical_date.hour }} "
            f"--out-dir {PROJECT_ROOT}/data/raw "
            "--api-key {{ var.value.get('seoul_bike_api_key', '') }} "
            f"--dsn \"{DSN}\" "
            "{{ '--live' if var.value.get('seoulbikepulse_live_mode', 'false') == 'true' else '' }}"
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
        append_env=True,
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

    # Observability: Airflow 3.x Task SDK의 dag_run 객체는 get_task_instance()를
    # 지원하지 않아(read-only 데이터 모델), Python 콜백에서 Airflow의 TaskInstance
    # ORM/DB 조회 API로 직접 각 태스크의 실제 상태를 확인한다.
    @task(task_id="record_metrics", trigger_rule="all_done")
    def record_metrics_task(**context):
        import subprocess
        from datetime import datetime, timezone

        from airflow.models import TaskInstance
        from airflow.utils.session import create_session
        from airflow.utils.state import State

        dag_run = context["dag_run"]
        ds = context["ds"]
        hour = context["logical_date"].hour

        with create_session() as session:
            tis = {
                t: session.query(TaskInstance)
                .filter(
                    TaskInstance.dag_id == dag_run.dag_id,
                    TaskInstance.run_id == dag_run.run_id,
                    TaskInstance.task_id == t,
                )
                .first()
                for t in PIPELINE_TASK_IDS
            }

        all_success = all(ti is not None and ti.state == State.SUCCESS for ti in tis.values())
        status = "success" if all_success else "failed"

        collect_ti = tis.get("collect_snapshot")
        if collect_ti and collect_ti.start_date:
            duration = (datetime.now(timezone.utc) - collect_ti.start_date).total_seconds()
        else:
            duration = 0.0

        cmd = [
            "python3", f"{PROJECT_ROOT}/monitoring/metrics_recorder.py",
            "--dag-id", "seoulbikepulse_batch",
            "--date", ds,
            "--hour", str(hour),
            "--dsn", DSN,
            "--status", status,
            "--pipeline-duration-sec", str(round(duration, 2)),
        ]
        print(f"[record_metrics] running: {' '.join(cmd)}")
        subprocess.run(cmd, check=True)

    record_metrics = record_metrics_task()

    collect >> load_raw >> dbt_run >> dbt_test >> reconciliation >> record_metrics


seoulbikepulse_batch()