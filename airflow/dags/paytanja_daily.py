"""PayTanja daily batch. No PySpark imports or service access at DAG parse time."""
from datetime import timedelta
from pathlib import Path

import pendulum
from airflow.sdk import DAG
from airflow.providers.standard.operators.bash import BashOperator

ROOT = Path(__file__).resolve().parents[2]

with DAG(
    dag_id="paytanja_daily",
    description="Bronze alertes → Silver → contrôle qualité → Gold",
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    schedule="0 2 * * *",
    catchup=False,
    max_active_runs=1,
    max_active_tasks=1,
    default_args={
        "owner": "paytanja",
        "retries": 1,
        "retry_delay": timedelta(minutes=2),
        "execution_timeout": timedelta(minutes=45),
    },
    tags=["paytanja", "iceberg", "batch"],
) as dag:
    common = dict(
        cwd=str(ROOT),
        append_env=True,
        skip_on_exit_code=None,
        trigger_rule="all_success",
    )

    drain_alerts = BashOperator(
        task_id="drain_alerts",
        bash_command="bash scripts/run_daily_stage.sh alerts",
        do_xcom_push=False, **common,
    )
    silver = BashOperator(
        task_id="silver",
        bash_command="bash scripts/run_daily_stage.sh silver",
        do_xcom_push=False, **common,
    )
    quality = BashOperator(
        task_id="quality",
        bash_command="bash scripts/run_daily_stage.sh quality",
        do_xcom_push=True, **common,
    )
    gold = BashOperator(
        task_id="gold",
        bash_command="bash scripts/run_daily_stage.sh gold",
        env={"PAYTANJA_EXPECTED_SNAPSHOT_ID": "{{ ti.xcom_pull(task_ids='quality') }}"},
        do_xcom_push=False, **common,
    )

    drain_alerts >> silver >> quality >> gold
