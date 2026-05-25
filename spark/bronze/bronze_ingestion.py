import argparse
import os
import logging

from pyspark.sql import DataFrame
from pyspark.sql.functions import (
    col,
    current_timestamp,
    get_json_object,
)
from pyspark.sql.types import StringType

import sys, os
sys.path.insert(0, '/opt/spark/jobs')
from utils.spark_session import get_spark_session

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger(__name__)

KAFKA_TOPICS = ",".join([
    "cdc.public.customers",
    "cdc.public.products",
    "cdc.public.orders",
    "cdc.public.order_items",
    "cdc.public.payments",
    "cdc.public.shipments",
])

BRONZE_PATH = "s3a://lakehouse/bronze/cdc_events/"
CHECKPOINT_PATH = "s3a://lakehouse/checkpoints/bronze/"


def read_kafka(spark):
    return (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", os.environ["KAFKA_BROKERS"])
        .option("subscribe", KAFKA_TOPICS)
        .option("startingOffsets", "latest")
        .option("failOnDataLoss", "false")
        .load()
    )


def transform(df: DataFrame) -> DataFrame:
    value_str = col("value").cast(StringType())
    return df.select(
        col("key").cast(StringType()).alias("record_key"),
        value_str.alias("raw_payload"),
        get_json_object(value_str, "$.__op").alias("__op"),
        get_json_object(value_str, "$.__ts_ms").alias("__ts_ms"),
        get_json_object(value_str, "$.__source_table").alias("__source_table"),
        get_json_object(value_str, "$.__source_txid").alias("__source_txid"),
        get_json_object(value_str, "$.__source_lsn").alias("__source_lsn"),
        col("topic").alias("kafka_topic"),
        col("partition").alias("kafka_partition"),
        col("offset").alias("kafka_offset"),
        current_timestamp().alias("ingested_at"),
    )


def log_batch(batch_df: DataFrame, batch_id: int) -> None:
    count = batch_df.count()
    tables = [r[0] for r in batch_df.select("__source_table").distinct().collect()]
    log.info("batch_id=%d rows=%d tables=%s", batch_id, count, tables)


def write_batch(batch_df: DataFrame, batch_id: int) -> None:
    log_batch(batch_df, batch_id)
    (
        batch_df.write
        .format("delta")
        .mode("append")
        .option("mergeSchema", "true")
        .partitionBy("__source_table")
        .save(BRONZE_PATH)
    )


def run_streaming(spark) -> None:
    raw = read_kafka(spark)
    transformed = transform(raw)

    query = (
        transformed.writeStream
        .option("checkpointLocation", CHECKPOINT_PATH)
        .trigger(processingTime="30 seconds")
        .foreachBatch(write_batch)
        .start()
    )
    query.awaitTermination()


def run_batch(spark) -> None:
    df = (
        spark.read
        .format("kafka")
        .option("kafka.bootstrap.servers", os.environ["KAFKA_BROKERS"])
        .option("subscribe", KAFKA_TOPICS)
        .option("startingOffsets", "earliest")
        .option("endingOffsets", "latest")
        .load()
    )
    transformed = transform(df)
    log_batch(transformed, batch_id=0)
    (
        transformed.write
        .format("delta")
        .mode("append")
        .option("mergeSchema", "true")
        .partitionBy("__source_table")
        .save(BRONZE_PATH)
    )


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--mode", choices=["streaming", "batch"], default="streaming")
    args = parser.parse_args()

    spark = get_spark_session("bronze-cdc-ingestion")

    if args.mode == "streaming":
        run_streaming(spark)
    else:
        run_batch(spark)


if __name__ == "__main__":
    main()
