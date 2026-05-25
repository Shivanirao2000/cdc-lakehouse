import argparse
import logging
import sys

sys.path.insert(0, '/opt/spark/jobs')

from pyspark.sql.functions import (
    col,
    count,
    countDistinct,
    lit,
    round as spark_round,
    sum as spark_sum,
    to_date,
    when,
)

from utils.spark_session import get_spark_session

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger(__name__)

SILVER_BASE = "s3a://lakehouse/silver/"
GOLD_PATH = "s3a://lakehouse/gold/repeat_customers/"


def run(spark, run_date: str) -> None:
    orders = (
        spark.read.format("delta").load(f"{SILVER_BASE}orders/")
        .filter(to_date(col("created_at")) <= run_date)
        .filter(col("is_deleted") == False)
        .select("id", "customer_id")
    )

    input_count = orders.count()
    log.info("orders input_rows=%d", input_count)

    orders_per_customer = (
        orders
        .groupBy("customer_id")
        .agg(count("id").alias("order_count"))
        .withColumn(
            "customer_segment",
            when(col("order_count") == 1, "one_time")
            .when(col("order_count").between(2, 4), "repeat")
            .otherwise("loyal"),
        )
    )

    total_customers = orders_per_customer.count()

    summary = (
        orders_per_customer
        .groupBy("customer_segment")
        .agg(count("customer_id").alias("customer_count"))
        .withColumn("run_date", lit(run_date))
        .withColumn(
            "repeat_customer_rate",
            spark_round(col("customer_count") / lit(total_customers), 4),
        )
        .select("run_date", "customer_segment", "customer_count", "repeat_customer_rate")
        .orderBy("customer_segment")
    )

    output_count = summary.count()
    log.info("repeat_customers output_rows=%d", output_count)

    (
        summary.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(GOLD_PATH)
    )


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--run_date", required=True, help="YYYY-MM-DD upper bound")
    args = parser.parse_args()

    spark = get_spark_session("gold-repeat-customers")
    run(spark, args.run_date)


if __name__ == "__main__":
    main()
