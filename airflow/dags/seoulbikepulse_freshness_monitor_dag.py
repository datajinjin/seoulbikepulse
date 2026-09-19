"""
Freshness Monitor DAG — 매시간 실행되어 어제/오늘 날짜의 결측 구간을 자동으로 감지하고,
발견되면 사람 개입 없이 즉시 재처리를 트리거한다.

이 DAG가 이 프로젝트에서 가장 강조하고 싶은 부분이다:
    "장애가 나면 어떻게 아는가?" -> 사람이 로그를 보기 전에 이 DAG가 먼저 안다.
    "복구는 어떻게 하는가?" -> 사람이 backfill DAG를 수동 트리거하기 전에 자동으로 시작된다.

흐름:
    check_freshness (freshness_check.py 실행, 결측 있으면 exit 1)
        -> [결측 있음] auto_recover (auto_recover.py 실행: 수집→적재→dbt→검증까지 자동)
        -> [결측 없음] skip (아무 것도 하지 않음)
        -> record_metrics (성공/실패/스킵 여부와 무관하게 항상 실행, Observability 기록)

record_metrics는 check_freshness의 실패(결측 발견은 정상적인 신호이므로) 자체를
파이프라인 실패로 취급하지 않는다. auto_recover가 실행됐다면 그 결과(success/failed)를,
스킵됐다면(결측이 애초에 없었다면) success로 판단한다. recovery_attempted는
auto_recover가 실제로 스킵되지 않고 실행됐는지로 정확히 판정한다 — 이전에는 복구가
성공해 결측이 사라지면 recovery_attempted도 false로 남는 문제가 있었다.

Airflow 3.x Task SDK의 dag_run 객체는 get_task_instance()를 지원하지 않아(read-only
데이터 모델), Python 콜백에서 TaskInstance ORM/DB 조회로 직접 상태를 확인한다
(seoulbikepulse_batch_dag.py와 동일한 패턴).
"""
from __future__ import annotations

from datetime import timedelta

import pendulum
from airflow.sdk import dag, task
from airflow.providers.standard.operators.bash import BashOperator

PROJECT_ROOT = "/opt/seoulbikepulse"
DBT_PROJECT_DIR = f"{PROJECT_ROOT}/dbt/seoulbikepulse"
DSN = "host=postgres dbname=seoulbikepulse user=sl_user password=sl_pass"


@dag(
    dag_id="seoulbikepulse_freshness_monitor",
    schedule="30 * * * *",
    start_date=pendulum.datetime(2026, 9, 1, tz="Asia/Seoul"),
    catchup=False,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=2)},
    tags=["seoulbikepulse", "monitoring", "self-healing"],
)
def seoulbikepulse_freshness_monitor():

    check_freshness = BashOperator(
        task_id="check_freshness",
        bash_command=(
            f"python3 {PROJECT_ROOT}/data_quality/freshness_check.py "
            "--date {{ ds }} "
            f"--dsn \"{DSN}\""
        ),
        # freshness_check.py는 결측이 있으면 exit code 1을 반환하므로,
        # Airflow는 이 태스크를 '실패'로 기록한다. 이 실패 자체가 auto_recover를 트리거하는 신호다.
    )

    auto_recover = BashOperator(
        task_id="auto_recover",
        bash_command=(
            f"cd {PROJECT_ROOT} && python3 data_quality/auto_recover.py "
            "--date {{ ds }} "
            f"--dsn \"{DSN}\""
        ),
        # check_freshness가 '실패'했을 때만(=결측이 있을 때만) 이 태스크를 실행한다.
        trigger_rule="all_failed",
    )

    @task(task_id="record_metrics", trigger_rule="all_done")
    def record_metrics_task(**context):
        import subprocess

        from airflow.models import TaskInstance
        from airflow.utils.session import create_session
        from airflow.utils.state import State

        dag_run = context["dag_run"]
        ds = context["ds"]

        with create_session() as session:
            auto_recover_ti = (
                session.query(TaskInstance)
                .filter(
                    TaskInstance.dag_id == dag_run.dag_id,
                    TaskInstance.run_id == dag_run.run_id,
                    TaskInstance.task_id == "auto_recover",
                )
                .first()
            )

        auto_recover_state = auto_recover_ti.state if auto_recover_ti else None

        # auto_recover가 스킵됐다면(결측이 없어서 애초에 안 돌았다면) 정상 흐름 -> success.
        # 실행됐다면 그 결과(success/failed)를 그대로 반영.
        if auto_recover_state in (State.SUCCESS, State.SKIPPED, None):
            status = "success"
        else:
            status = "failed"

        # auto_recover가 실제로 스킵되지 않고 실행됐는지로 recovery_attempted를 정확히 판정한다.
        recovery_attempted = auto_recover_state not in (State.SKIPPED, None)

        cmd = [
            "python3", f"{PROJECT_ROOT}/monitoring/metrics_recorder.py",
            "--dag-id", "seoulbikepulse_freshness_monitor",
            "--date", ds,
            "--dsn", DSN,
            "--status", status,
        ]
        if recovery_attempted:
            cmd.append("--recovery-attempted")

        print(f"[record_metrics] auto_recover_state={auto_recover_state} -> status={status}, recovery_attempted={recovery_attempted}")
        print(f"[record_metrics] running: {' '.join(cmd)}")
        subprocess.run(cmd, check=True)

    record_metrics = record_metrics_task()

    check_freshness >> auto_recover >> record_metrics


seoulbikepulse_freshness_monitor()