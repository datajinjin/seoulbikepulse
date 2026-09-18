"""
SeoulBikePulse Backfill DAG. 특정 날짜+시간 파티션만 수동으로 재처리한다.
load_raw.py가 (batch_dt, batch_hour) 단위로 delete-then-insert하므로 몇 번을 실행해도 안전하다.
"""
from __future__ import annotations

import pendulum
from airflow.sdk import dag, Param
from airflow.providers.standard.operators.bash import BashOperator

PROJECT_ROOT = "/opt/seoulbikepulse"
DBT_PROJECT_DIR = f"{PROJECT_ROOT}/dbt/seoulbikepulse"


@dag(
    dag_id="seoulbikepulse_backfill",
    schedule=None,
    start_date=pendulum.datetime(2026, 9, 1, tz="Asia/Seoul"),
    catchup=False,
    tags=["seoulbikepulse", "backfill", "manual"],
    params={
        "target_date": Param("2026-09-01", type="string"),
        "target_hour": Param(8, type="integer"),
    },
)
def seoulbikepulse_backfill():

    reload_raw = BashOperator(
        task_id="reload_raw_partition",
        bash_command=(
            f"python3 {PROJECT_ROOT}/ingestion/load_raw.py "
            "--date {{ params.target_date }} --hour {{ params.target_hour }} "
            f"--raw-dir {PROJECT_ROOT}/data/raw "
            "--dsn \"host=postgres dbname=seoulbikepulse user=sl_user password=sl_pass\""
        ),
    )

    dbt_rebuild = BashOperator(
        task_id="dbt_rebuild",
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

    reload_raw >> dbt_rebuild >> dbt_test


seoulbikepulse_backfill()