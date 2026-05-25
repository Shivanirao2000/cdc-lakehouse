from datetime import datetime

from airflow import DAG
from airflow.operators.bash import BashOperator

default_args = {
    "owner": "airflow",
    "start_date": datetime(2026, 1, 1),
    "retries": 1,
}

with DAG(
    dag_id="dag_daily_refresh",
    default_args=default_args,
    schedule="0 2 * * *",
    catchup=False,
    description="Daily 02:00 UTC refresh: silver → gold → dbt run/test → notify",
) as dag:

    silver_incremental = BashOperator(
        task_id="silver_incremental",
        bash_command="echo 'silver incremental run_date={{ ds }}'",
    )

    gold_refresh = BashOperator(
        task_id="gold_refresh",
        bash_command="echo 'gold refresh run_date={{ ds }}'",
    )

    dbt_run = BashOperator(
        task_id="dbt_run",
        bash_command="echo 'dbt run'",
    )

    dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command="echo 'dbt test'",
    )

    notify_success = BashOperator(
        task_id="notify_success",
        bash_command="echo 'pipeline complete {{ ds }}'",
    )

    silver_incremental >> gold_refresh >> dbt_run >> dbt_test >> notify_success
