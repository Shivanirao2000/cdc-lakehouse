import argparse
import logging
import sys

sys.path.insert(0, '/opt/spark/jobs')

from pyspark.sql.functions import (
    col,
    count,
    countDistinct,
    date_format,
    min as spark_min,
    months_between,
    round as spark_round,
    to_date,
    trunc,
)
from pyspark.sql.window import Window
from pyspark.sql import functions as F

from utils.spark_session import get_spark_session

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger(__name__)

SILVER_BASE = "s3a://lakehouse/silver/"
GOLD_PATH = "s3a://lakehouse/gold/cohort_retention/"


def run(spark, run_date: str) -> None:
    orders = (
        spark.read.format("delta").load(f"{SILVER_BASE}orders/")
        .filter(col("is_deleted") == False)
        .filter(to_date(col("created_at")) <= run_date)
        .select("id", "customer_id", "created_at")
    )

    input_count = orders.count()
    log.info("orders input_rows=%d", input_count)

    # First order month per customer = their cohort
    cohorts = (
        orders
        .groupBy("customer_id")
        .agg(
            trunc(spark_min("created_at"), "month").alias("cohort_month"),
        )
    )

    # Join each order back to its customer's cohort month
    orders_with_cohort = (
        orders
        .join(cohorts, on="customer_id", how="inner")
        .withColumn("order_month", trunc(col("created_at"), "month"))
        .withColumn(
            "period_number",
            F.floor(months_between(col("order_month"), col("cohort_month"))).cast("int"),
        )
    )

    # Cohort sizes (customers at period 0)
    cohort_sizes = (
        orders_with_cohort
        .filter(col("period_number") == 0)
        .groupBy("cohort_month")
        .agg(countDistinct("customer_id").alias("cohort_size"))
    )

    # Retained customers per cohort × period
    retention_raw = (
        orders_with_cohort
        .groupBy("cohort_month", "period_number")
        .agg(countDistinct("customer_id").alias("retained_customers"))
    )

    retention = (
        retention_raw
        .join(cohort_sizes, on="cohort_month", how="left")
        .withColumn(
            "retention_rate",
            spark_round(col("retained_customers") / col("cohort_size"), 4),
        )
        .select(
            date_format(col("cohort_month"), "yyyy-MM").alias("cohort_month"),
            col("period_number"),
            col("cohort_size"),
            col("retained_customers"),
            col("retention_rate"),
        )
        .orderBy("cohort_month", "period_number")
    )

    output_count = retention.count()
    log.info("cohort_retention output_rows=%d", output_count)

    (
        retention.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(GOLD_PATH)
    )


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--run_date", required=True, help="YYYY-MM-DD upper bound")
    args = parser.parse_args()

    spark = get_spark_session("gold-cohort-retention")
    run(spark, args.run_date)


if __name__ == "__main__":
    main()
