import argparse
import logging
import sys

sys.path.insert(0, '/opt/spark/jobs')

from pyspark.sql.functions import (
    col,
    max as spark_max,
    min as spark_min,
    sum as spark_sum,
    to_date,
    when,
)

from utils.spark_session import get_spark_session

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger(__name__)

SILVER_BASE = "s3a://lakehouse/silver/"
GOLD_PATH = "s3a://lakehouse/gold/customer_ltv/"

# LTV tier thresholds (currency units)
LTV_MID = 500
LTV_HIGH = 2000
LTV_VIP = 5000


def run(spark, run_date: str) -> None:
    customers = (
        spark.read.format("delta").load(f"{SILVER_BASE}customers/")
        .filter(col("is_deleted") == False)
        .select("id", "email", "full_name", "country", "tier")
    )

    payments = (
        spark.read.format("delta").load(f"{SILVER_BASE}payments/")
        .filter(col("status") == "completed")
        .filter(col("is_deleted") == False)
        .select("order_id", "amount")
    )

    orders = (
        spark.read.format("delta").load(f"{SILVER_BASE}orders/")
        .filter(col("is_deleted") == False)
        .filter(to_date(col("created_at")) <= run_date)
        .select("id", "customer_id", "created_at")
    )

    log.info("customers input_rows=%d", customers.count())
    log.info("payments input_rows=%d", payments.count())
    log.info("orders input_rows=%d", orders.count())

    orders_with_payments = (
        orders
        .join(payments, orders["id"] == payments["order_id"], "inner")
    )

    customer_spend = (
        orders_with_payments
        .groupBy("customer_id")
        .agg(
            spark_sum("amount").alias("total_ltv"),
            spark_min("created_at").alias("first_order_date"),
            spark_max("created_at").alias("last_order_date"),
        )
    )

    ltv = (
        customer_spend
        .join(customers, customer_spend["customer_id"] == customers["id"], "left")
        .withColumn(
            "ltv_tier",
            when(col("total_ltv") >= LTV_VIP, "vip")
            .when(col("total_ltv") >= LTV_HIGH, "high")
            .when(col("total_ltv") >= LTV_MID, "mid")
            .otherwise("low"),
        )
        .select(
            col("customer_id"),
            col("email"),
            col("full_name"),
            col("country"),
            col("tier").alias("customer_tier"),
            col("total_ltv"),
            col("ltv_tier"),
            to_date(col("first_order_date")).alias("first_order_date"),
            to_date(col("last_order_date")).alias("last_order_date"),
        )
        .orderBy(col("total_ltv").desc())
    )

    output_count = ltv.count()
    log.info("customer_ltv output_rows=%d", output_count)

    (
        ltv.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(GOLD_PATH)
    )


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--run_date", required=True, help="YYYY-MM-DD upper bound")
    args = parser.parse_args()

    spark = get_spark_session("gold-customer-ltv")
    run(spark, args.run_date)


if __name__ == "__main__":
    main()
