from datetime import timedelta

import pendulum
from airflow.sdk import DAG
from airflow.providers.standard.operators.bash import BashOperator


with DAG(
    dag_id="test_retry_behavior",
    start_date=pendulum.datetime(2026, 12, 27, tz="UTC"),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["test"]
) as dag:

    retry_probe = BashOperator(
        task_id="retry_probe",
        bash_command=(
            'if [ "{{ ti.try_number }}" = "1" ]; then '
            'echo "Simulated failure"; exit 1; '
            'fi; echo "Recovery successful"'
        ),
        retries=1,
        retry_delay=timedelta(seconds=20)
    )

    verify_dependency = BashOperator(
        task_id="verify_dependency",
        bash_command='echo "Previous task completed successfully"'
    )

    retry_probe >> verify_dependency