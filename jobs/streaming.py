#!/usr/bin/env python3
"""Spark Structured Streaming: Membaca event JSON Lines dari Kafka,
melakukan validasi, deduplikasi berbasis watermark, agregasi jendela 1 menit,
dan menyimpan ringkasan ke Apache Cassandra.
"""

import argparse
import os
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import DoubleType, StringType, StructType

EVENT_SCHEMA = (
    StructType()
    .add("event_id", StringType(), True)
    .add("event_time", StringType(), True)
    .add("category", StringType(), True)
    .add("country", StringType(), True)
    .add("order_status", StringType(), True)
    .add("transaction_value", DoubleType(), True)
    .add("profit_value", DoubleType(), True)
)


def parse_and_validate_events(raw_df):
    """Mem-parsing payload JSON Kafka serta menyaring event tidak valid."""
    parsed = raw_df.select(F.from_json(F.col("value").cast("string"), EVENT_SCHEMA).alias("e")).select("e.*")
    with_ts = parsed.withColumn("event_ts", F.to_timestamp(F.col("event_time")))
    valid_events = with_ts.filter(
        F.col("event_id").isNotNull()
        & F.col("event_ts").isNotNull()
        & F.col("category").isNotNull()
        & (F.length(F.trim(F.col("category"))) > 0)
        & F.col("order_status").isNotNull()
        & F.col("transaction_value").isNotNull()
        & (F.col("transaction_value") > 0)
        & F.col("profit_value").isNotNull()
        & (F.col("profit_value") >= 0)
    )
    return valid_events


def build_windowed_aggregation(valid_events, watermark_delay="5 minutes", window_duration="1 minute"):
    """Agregasi jendela waktu 1 menit per kategori dengan watermark & deduplikasi event_id."""
    deduped = valid_events.withWatermark("event_ts", watermark_delay).dropDuplicates(["event_id", "event_ts"])

    windowed = (
        deduped.groupBy(F.window(F.col("event_ts"), window_duration), F.col("category"))
        .agg(
            F.count("*").alias("total_events"),
            F.sum(F.when(F.col("order_status") == "Completed", 1).otherwise(0)).alias("completed_events"),
            F.sum(F.when(F.col("order_status") == "Returned", 1).otherwise(0)).alias("returned_events"),
            F.sum(F.when(F.col("order_status") == "Cancelled", 1).otherwise(0)).alias("cancelled_events"),
            F.round(
                F.sum(F.when(F.col("order_status") == "Completed", F.col("transaction_value")).otherwise(0.0)), 2
            ).alias("completed_sales_usd"),
            F.round(
                F.sum(F.when(F.col("order_status") == "Completed", F.col("profit_value")).otherwise(0.0)), 2
            ).alias("completed_profit_usd"),
        )
        .select(
            F.col("category"),
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            F.col("total_events"),
            F.col("completed_events"),
            F.col("returned_events"),
            F.col("cancelled_events"),
            F.col("completed_sales_usd"),
            F.col("completed_profit_usd"),
            F.current_timestamp().alias("updated_at"),
        )
    )
    return windowed


def main():
    parser = argparse.ArgumentParser(description="Spark Structured Streaming Kafka -> Cassandra.")
    parser.add_argument("--kafka-bootstrap", default="kafka:9092", help="Alamat broker Kafka")
    parser.add_argument("--topic", default="ecommerce_events", help="Nama topic Kafka")
    parser.add_argument(
        "--cassandra-host",
        default=os.environ.get("CASSANDRA_HOST", "cassandra"),
        help="Hostname Apache Cassandra",
    )
    parser.add_argument("--keyspace", default="uas_ecommerce", help="Nama keyspace Cassandra")
    parser.add_argument("--table", default="streaming_category_per_minute", help="Nama tabel Cassandra")
    parser.add_argument(
        "--checkpoint",
        default="hdfs://namenode:8020/user/hadoop/checkpoint/streaming_ecommerce",
        help="Path checkpoint HDFS",
    )
    parser.add_argument(
        "--trigger-interval",
        default="2 seconds",
        help="Interval micro-batch Spark Structured Streaming (contoh: '2 seconds')",
    )
    args = parser.parse_args()

    spark = (
        SparkSession.builder.appName("UAS-Ecommerce-Streaming")
        .config("spark.cassandra.connection.host", args.cassandra_host)
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    raw_stream = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", args.kafka_bootstrap)
        .option("subscribe", args.topic)
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
        .load()
    )

    valid_events = parse_and_validate_events(raw_stream)
    windowed = build_windowed_aggregation(valid_events)

    def write_to_cassandra(batch_df, batch_id):
        row_cnt = batch_df.count()
        print(f"[streaming] micro-batch={batch_id} aggregated_rows={row_cnt}")
        if row_cnt > 0:
            (
                batch_df.write.format("org.apache.spark.sql.cassandra")
                .mode("append")
                .options(keyspace=args.keyspace, table=args.table)
                .save()
            )

    query = (
        windowed.writeStream.outputMode("update")
        .trigger(processingTime=args.trigger_interval)
        .foreachBatch(write_to_cassandra)
        .option("checkpointLocation", args.checkpoint)
        .start()
    )
    query.awaitTermination()


if __name__ == "__main__":
    main()
