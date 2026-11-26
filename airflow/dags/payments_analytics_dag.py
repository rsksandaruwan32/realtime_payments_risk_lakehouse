from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

default_args = {
    "owner": "data-platform",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="payments_analytics_daily",
    default_args=default_args,
    start_date=datetime(2026, 11, 1),
    schedule="0 2 * * *",
    catchup=False,
    tags=["payments", "risk", "dbt", "lakehouse"],
) as dag:

    validate_lakehouse = BashOperator(
        task_id="validate_lakehouse",
        bash_command="python -m src.streaming.validate_bronze",
    )

    run_dbt = BashOperator(
        task_id="run_dbt_models",
        bash_command="cd /opt/airflow/dbt && dbt build --target local",
    )

    validate_lakehouse >> run_dbt