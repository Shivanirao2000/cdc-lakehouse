import argparse
import logging
import sys

sys.path.insert(0, '/opt/spark/jobs')

from pyspark.sql.functions import (
    col,
    dense_rank,
    sum as spark_sum,
    to_date,
)
from pyspark.sql.window import Window

from utils.spark_session import get_spark_session

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger(__name__)

SILVER_BASE = "s3a://lakehouse/silver/"
GOLD_PATH = "s3a://lakehouse/gold/top_products/"


def run(spark, run_date: str) -> None:
    orders = (
        spark.read.format("delta").load(f"{SILVER_BASE}orders/")
        .filter(col("status") == "delivered")
        .filter(to_date(col("created_at")) <= run_date)
        .select("id")
    )

    order_items = (
        spark.read.format("delta").load(f"{SILVER_BASE}order_items/")
        .filter(col("is_deleted") == False)
        .select("order_id", "product_id", "quantity", "unit_price")
    )

    products = (
        spark.read.format("delta").load(f"{SILVER_BASE}products/")
        .filter(col("is_deleted") == False)
        .select("id", "sku", "name", "category")
    )

    log.info("orders input_rows=%d", orders.count())
    log.info("order_items input_rows=%d", order_items.count())
    log.info("products input_rows=%d", products.count())

    joined = (
        order_items
        .join(orders, order_items["order_id"] == orders["id"], "inner")
        .join(products, order_items["product_id"] == products["id"], "inner")
    )

    aggregated = (
        joined
        .groupBy(
            order_items["product_id"],
            products["sku"],
            products["name"],
            products["category"],
        )
        .agg(
            spark_sum("quantity").alias("total_units_sold"),
            spark_sum(col("quantity") * col("unit_price")).alias("total_revenue"),
        )
    )

    window = Window.orderBy(col("total_revenue").desc())

    ranked = (
        aggregated
        .withColumn("revenue_rank", dense_rank().over(window))
        .orderBy("revenue_rank")
    )

    output_count = ranked.count()
    log.info("top_products output_rows=%d", output_count)

    (
        ranked.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(GOLD_PATH)
    )


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--run_date", required=True, help="YYYY-MM-DD upper bound")
    args = parser.parse_args()

    spark = get_spark_session("gold-top-products")
    run(spark, args.run_date)


if __name__ == "__main__":
    main()
