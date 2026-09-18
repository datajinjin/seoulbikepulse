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

trigger_rule을 이용해 check_freshness가 실패(=결측 발견)했을 때만 auto_recover가 실행되도록
분기한다. 실무에서는 여기에 Slack 알림을 추가해 "자동 복구가 실행되었다"는 것을
사람에게도 통지하는 것이 좋다 (이 프로젝트는 로그 기록 + pipeline_metrics 테이블로 대체).
"""
from __future__ import annotations

from datetime import timedelta

import pendulum
from airflow.sdk import dag
from airflow.providers.standard.operators.bash import BashOperator

PROJECT_ROOT = "/opt/seoulbikepulse"
DBT_PROJECT_DIR = f"{PROJECT_ROOT}/dbt/seoulbikepulse"
DSN = "host=postgres dbname=seoulbikepulse user=sl_user password=sl_pass"


@dag(
    dag_id="seoulbikepulse_freshness_monitor",
    schedule="30 * * * *",  # 매시 30분 (정시 수집 DAG가 끝난 뒤 여유를 두고 점검)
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

    # Observability: check_freshness/auto_recover가 성공했든, 실패했든, 스킵됐든
    # 상관없이(all_done) 항상 실행되어 그날의 상태를 ops.pipeline_metrics에 남긴다.
    record_metrics = BashOperator(
        task_id="record_metrics",
        bash_command=(
            f"python3 {PROJECT_ROOT}/monitoring/metrics_recorder.py "
            "--dag-id seoulbikepulse_freshness_monitor "
            "--date {{ ds }} "
            f"--dsn \"{DSN}\""
        ),
        trigger_rule="all_done",
    )

    check_freshness >> auto_recover >> record_metrics


seoulbikepulse_freshness_monitor()