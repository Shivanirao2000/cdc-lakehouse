import argparse
import logging
import sys

sys.path.insert(0, '/opt/spark/jobs')

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import (
    col,
    current_timestamp,
    from_json,
    split,
    element_at,
)
from pyspark.sql.types import (
    DecimalType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)
from pyspark.sql.window import Window
from pyspark.sql import functions as F

from utils.spark_session import get_spark_session

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger(__name__)

BRONZE_PATH = "s3a://lakehouse/bronze/cdc_events/"
SILVER_BASE = "s3a://lakehouse/silver/"

# ── schemas ───────────────────────────────────────────────────────────────────

SCHEMAS = {
    "customers": StructType([
        StructField("id",         IntegerType(),       True),
        StructField("email",      StringType(),        True),
        StructField("full_name",  StringType(),        True),
        StructField("created_at", TimestampType(),     True),
        StructField("country",    StringType(),        True),
        StructField("tier",       StringType(),        True),
    ]),
    "products": StructType([
        StructField("id",         IntegerType(),       True),
        StructField("sku",        StringType(),        True),
        StructField("name",       StringType(),        True),
        StructField("category",   StringType(),        True),
        StructField("price",      DecimalType(10, 2),  True),
        StructField("stock_qty",  IntegerType(),       True),
        StructField("created_at", TimestampType(),     True),
    ]),
    "orders": StructType([
        StructField("id",           IntegerType(),      True),
        StructField("customer_id",  IntegerType(),      True),
        StructField("status",       StringType(),       True),
        StructField("created_at",   TimestampType(),    True),
        StructField("updated_at",   TimestampType(),    True),
        StructField("total_amount", DecimalType(10, 2), True),
    ]),
    "order_items": StructType([
        StructField("id",         IntegerType(),      True),
        StructField("order_id",   IntegerType(),      True),
        StructField("product_id", IntegerType(),      True),
        StructField("quantity",   IntegerType(),      True),
        StructField("unit_price", DecimalType(10, 2), True),
    ]),
    "payments": StructType([
        StructField("id",       IntegerType(),      True),
        StructField("order_id", IntegerType(),      True),
        StructField("method",   StringType(),       True),
        StructField("status",   StringType(),       True),
        StructField("amount",   DecimalType(10, 2), True),
        StructField("paid_at",  TimestampType(),    True),
    ]),
    "shipments": StructType([
        StructField("id",              IntegerType(),  True),
        StructField("order_id",        IntegerType(),  True),
        StructField("carrier",         StringType(),   True),
        StructField("tracking_number", StringType(),   True),
        StructField("shipped_at",      TimestampType(), True),
        StructField("delivered_at",    TimestampType(), True),
    ]),
}


# ── per-table processing ──────────────────────────────────────────────────────

def process_table(bronze: DataFrame, table_name: str, schema: StructType) -> DataFrame:
    filtered = bronze.filter(
        element_at(split(col("kafka_topic"), r"\."), -1) == table_name
    ).cache()

    input_count = filtered.count()

    window = Window.partitionBy("id").orderBy(col("__ts_ms_long").desc())

    deduped = (
        filtered
        .withColumn("_parsed", from_json(col("raw_payload"), schema))
        .select(
            col("_parsed.*"),
            col("__op").alias("cdc_operation"),
            col("__ts_ms").cast(LongType()).alias("__ts_ms_long"),
            (col("__ts_ms").cast(LongType()) / 1000).cast(TimestampType()).alias("event_ts"),
            col("__source_txid"),
            col("__source_lsn"),
            col("kafka_topic"),
            col("kafka_partition"),
            col("kafka_offset"),
            col("ingested_at"),
            col("record_key"),
        )
        .withColumn("is_deleted", col("cdc_operation") == "d")
        .withColumn("processed_at", current_timestamp())
        .filter(col("id").isNotNull())
        .withColumn("_row_num", F.row_number().over(window))
        .filter(col("_row_num") == 1)
        .drop("_row_num", "__ts_ms_long")
    )

    output_count = deduped.count()
    filtered.unpersist()
    log.info("table=%s input_rows=%d output_rows=%d", table_name, input_count, output_count)

    return deduped


def write_silver(df: DataFrame, table_name: str) -> None:
    (
        df.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(f"{SILVER_BASE}{table_name}/")
    )


# ── run modes ─────────────────────────────────────────────────────────────────

def run_batch(spark: SparkSession) -> None:
    bronze = spark.read.format("delta").load(BRONZE_PATH)

    for table_name, schema in SCHEMAS.items():
        silver_df = process_table(bronze, table_name, schema)
        write_silver(silver_df, table_name)


def run_streaming(_: SparkSession) -> None:
    raise NotImplementedError(
        "Streaming mode is not yet implemented for silver processing. "
        "Run with --mode batch."
    )


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--mode", choices=["streaming", "batch"], default="batch")
    args = parser.parse_args()

    spark = get_spark_session("silver-cdc-processing")

    if args.mode == "streaming":
        run_streaming(spark)
    else:
        run_batch(spark)


if __name__ == "__main__":
    main()
