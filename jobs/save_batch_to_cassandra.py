#!/usr/bin/env python3
"""Menyimpan hasil agregasi Batch Spark dari HDFS Parquet ke Apache Cassandra."""

import argparse
import os
from pyspark.sql import SparkSession, functions as F


def main():
    parser = argparse.ArgumentParser(description="Write Spark batch Parquet results to Cassandra.")
    parser.add_argument(
        "--storage-base",
        default=os.environ.get("HDFS_BASE", "hdfs://namenode:8020/user/hadoop"),
        help="Base URI HDFS tempat output Parquet berada",
    )
    parser.add_argument(
        "--cassandra-host",
        default=os.environ.get("CASSANDRA_HOST", "cassandra"),
        help="Hostname Apache Cassandra",
    )
    parser.add_argument("--keyspace", default="uas_ecommerce", help="Nama keyspace Cassandra")
    args = parser.parse_args()

    spark = (
        SparkSession.builder.appName("UAS-Batch-To-Cassandra")
        .config("spark.cassandra.connection.host", args.cassandra_host)
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    output_base = f"{args.storage_base.rstrip('/')}/output"

    try:
        # 1. Category Profitability
        df_cat = spark.read.parquet(f"{output_base}/category_profitability").withColumn(
            "updated_at", F.current_timestamp()
        )
        (
            df_cat.write.format("org.apache.spark.sql.cassandra")
            .mode("append")
            .options(keyspace=args.keyspace, table="batch_category_profitability")
            .save()
        )
        print(f"[OK] batch_category_profitability: {df_cat.count()} rows")

        # 2. Country Performance
        df_cnt = spark.read.parquet(f"{output_base}/country_performance").withColumn(
            "updated_at", F.current_timestamp()
        )
        (
            df_cnt.write.format("org.apache.spark.sql.cassandra")
            .mode("append")
            .options(keyspace=args.keyspace, table="batch_country_performance")
            .save()
        )
        print(f"[OK] batch_country_performance: {df_cnt.count()} rows")

        # 3. Monthly Sales Trend (Partition Key: order_year, Clustering Key: year_month)
        df_trn = (
            spark.read.parquet(f"{output_base}/monthly_sales_trend")
            .withColumn("order_year", F.substring(F.col("year_month"), 1, 4).cast("int"))
            .withColumn("updated_at", F.current_timestamp())
        )
        (
            df_trn.write.format("org.apache.spark.sql.cassandra")
            .mode("append")
            .options(keyspace=args.keyspace, table="batch_monthly_sales_trend")
            .save()
        )
        print(f"[OK] batch_monthly_sales_trend: {df_trn.count()} rows")

        # 4. Order Status Summary
        df_status = spark.read.parquet(f"{output_base}/order_status_summary").withColumn(
            "updated_at", F.current_timestamp()
        )
        (
            df_status.write.format("org.apache.spark.sql.cassandra")
            .mode("append")
            .options(keyspace=args.keyspace, table="batch_order_status_summary")
            .save()
        )
        print(f"[OK] batch_order_status_summary: {df_status.count()} rows")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
