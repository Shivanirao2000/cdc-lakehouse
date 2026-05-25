import argparse
import logging
import sys

sys.path.insert(0, '/opt/spark/jobs')

from pyspark.sql.functions import (
    col,
    count,
    lit,
    round as spark_round,
    to_date,
)

from utils.spark_session import get_spark_session

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger(__name__)

SILVER_BASE = "s3a://lakehouse/silver/"
GOLD_PATH = "s3a://lakehouse/gold/order_funnel/"


def run(spark, run_date: str) -> None:
    orders = (
        spark.read.format("delta").load(f"{SILVER_BASE}orders/")
        .filter(to_date(col("created_at")) <= run_date)
        .filter(col("is_deleted") == False)
    )

    input_count = orders.count()
    log.info("orders input_rows=%d", input_count)

    by_status = (
        orders
        .groupBy("status")
        .agg(count("id").alias("order_count"))
    )

    total = orders.count()

    funnel = (
        by_status
        .withColumn("funnel_date", lit(run_date))
        .withColumnRenamed("status", "stage")
        .withColumn(
            "conversion_rate",
            spark_round(col("order_count") / lit(total), 4),
        )
        .select("funnel_date", "stage", "order_count", "conversion_rate")
        .orderBy(col("order_count").desc())
    )

    output_count = funnel.count()
    log.info("order_funnel output_rows=%d", output_count)

    (
        funnel.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(GOLD_PATH)
    )


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--run_date", required=True, help="YYYY-MM-DD upper bound")
    args = parser.parse_args()

    spark = get_spark_session("gold-order-funnel")
    run(spark, args.run_date)


if __name__ == "__main__":
    main()
