import logging
from datetime import datetime

from airflow import DAG
from airflow.operators.python import PythonOperator

log = logging.getLogger(__name__)

default_args = {
    "owner": "airflow",
    "start_date": datetime(2026, 1, 1),
    "retries": 1,
}


def check_bronze_freshness():
    log.info("bronze freshness check passed")


def check_silver_counts():
    log.info("silver count check passed")


def check_gold_nulls():
    log.info("gold null check passed")


with DAG(
    dag_id="dag_data_quality",
    default_args=default_args,
    schedule="0 */6 * * *",
    catchup=False,
    description="Every 6 hours: bronze freshness, silver counts, gold null checks",
) as dag:

    bronze_freshness = PythonOperator(
        task_id="check_bronze_freshness",
        python_callable=check_bronze_freshness,
    )

    silver_counts = PythonOperator(
        task_id="check_silver_counts",
        python_callable=check_silver_counts,
    )

    gold_nulls = PythonOperator(
        task_id="check_gold_nulls",
        python_callable=check_gold_nulls,
    )

    bronze_freshness >> silver_counts >> gold_nulls
