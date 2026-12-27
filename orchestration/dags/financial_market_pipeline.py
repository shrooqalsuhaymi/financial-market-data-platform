from datetime import timedelta

import pendulum
from airflow.sdk import DAG
from airflow.providers.standard.operators.bash import BashOperator


with DAG(
    dag_id="financial_market_pipeline",
    description="Incremental market data pipeline",
    start_date=pendulum.datetime(2026, 12, 27, tz="UTC"),
    schedule="*/5 * * * *",
    catchup=False,
    max_active_runs=1,
    max_active_tasks=1,
    default_args={
        "retries": 2,
        "retry_delay": timedelta(minutes=1)
    },
    tags=["financial-market", "elt"]
) as dag:

    ingest_incremental = BashOperator(
        task_id="ingest_incremental",
        bash_command=(
            "/opt/airflow/venvs/pipeline/bin/python "
            "-u main.py --mode incremental"
        ),
        cwd="/opt/airflow/project",
        execution_timeout=timedelta(minutes=10),
        do_xcom_push=False,
        skip_on_exit_code=None
    )

    build_gold = BashOperator(
        task_id="build_gold",
        bash_command=(
            "/opt/airflow/venvs/dbt/bin/dbt build "
            "--project-dir analytics --profiles-dir analytics"
        ),
        cwd="/opt/airflow/project",
        execution_timeout=timedelta(minutes=5),
        do_xcom_push=False,
        skip_on_exit_code=None
    )

    ingest_incremental >> build_gold