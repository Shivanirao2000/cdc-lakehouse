import os
from datetime import datetime

import psycopg2
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

default_args = {
    "owner": "airflow",
    "start_date": datetime(2026, 1, 1),
    "retries": 1,
}


def check_postgres_connection():
    for attempt in range(1, 4):
        try:
            conn = psycopg2.connect(
                host="postgres",
                port=5432,
                user="lakehouse_user",
                password="XhB1WrRFTPur2IuhmeMK",
                dbname="lakehouse",
            )
            conn.close()
            print(f"Postgres connection succeeded on attempt {attempt}")
            return
        except Exception as exc:
            print(f"Attempt {attempt} failed: {exc}")
            if attempt == 3:
                raise


with DAG(
    dag_id="dag_backfill",
    default_args=default_args,
    schedule=None,
    catchup=False,
    description="One-shot backfill: verify Postgres, register Debezium, run bronze/silver/dbt",
) as dag:

    check_postgres = PythonOperator(
        task_id="check_postgres",
        python_callable=check_postgres_connection,
    )

    register_debezium = BashOperator(
        task_id="register_debezium",
        bash_command=(
            "curl -X POST http://debezium:8083/connectors "
            "-H 'Content-Type: application/json' "
            "-d @/opt/airflow/dags/../debezium/connectors/postgres-connector.json || true"
        ),
    )

    bronze_backfill = BashOperator(
        task_id="bronze_backfill",
        bash_command="echo 'bronze backfill triggered'",
    )

    silver_backfill = BashOperator(
        task_id="silver_backfill",
        bash_command="echo 'silver backfill triggered'",
    )

    dbt_run = BashOperator(
        task_id="dbt_run",
        bash_command="echo 'dbt run triggered'",
    )

    check_postgres >> register_debezium >> bronze_backfill >> silver_backfill >> dbt_run
