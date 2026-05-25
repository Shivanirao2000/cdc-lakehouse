import argparse
import logging
import sys

sys.path.insert(0, '/opt/spark/jobs')

from pyspark.sql.functions import (
    avg,
    col,
    count,
    countDistinct,
    sum as spark_sum,
    to_date,
)

from utils.spark_session import get_spark_session

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger(__name__)

SILVER_BASE = "s3a://lakehouse/silver/"
GOLD_PATH = "s3a://lakehouse/gold/daily_revenue/"


def run(spark, run_date: str) -> None:
    orders = (
        spark.read.format("delta").load(f"{SILVER_BASE}orders/")
        .filter(col("status") == "delivered")
        .filter(to_date(col("created_at")) <= run_date)
        .select("id", "created_at")
    )

    payments = (
        spark.read.format("delta").load(f"{SILVER_BASE}payments/")
        .filter(col("status") == "completed")
        .select("order_id", "amount")
    )

    log.info("orders input_rows=%d", orders.count())
    log.info("payments input_rows=%d", payments.count())

    daily = (
        orders.join(payments, orders["id"] == payments["order_id"], "inner")
        .groupBy(to_date(col("created_at")).alias("revenue_date"))
        .agg(
            spark_sum("amount").alias("total_revenue"),
            countDistinct("id").alias("order_count"),
            avg("amount").alias("avg_order_value"),
        )
        .orderBy("revenue_date")
    )

    output_count = daily.count()
    log.info("daily_revenue output_rows=%d", output_count)

    (
        daily.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(GOLD_PATH)
    )


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--run_date", required=True, help="YYYY-MM-DD upper bound")
    args = parser.parse_args()

    spark = get_spark_session("gold-daily-revenue")
    run(spark, args.run_date)


if __name__ == "__main__":
    main()
