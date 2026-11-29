#!/usr/bin/env python3
"""Ekspor hasil agregasi kecil dari HDFS Parquet ke CSV lokal untuk visualisasi & dashboard."""

import argparse
import os
from pyspark.sql import SparkSession

DATASETS = {
    "category_profitability": "out_kategori",
    "country_performance": "out_negara",
    "monthly_sales_trend": "out_tren",
    "return_cancellation_by_category": "out_retur_kategori",
    "return_reason_distribution": "out_alasan_retur",
    "profit_margin_analysis": "out_margin",
    "executive_summary": "out_ringkasan_eksekutif",
    "order_status_summary": "out_status_pesanan",
}


def main():
    parser = argparse.ArgumentParser(description="Ekspor Parquet hasil Spark ke CSV.")
    parser.add_argument(
        "--storage-base",
        default=os.environ.get("HDFS_BASE", "hdfs://namenode:8020/user/hadoop"),
        help="Base URI HDFS atau direktori lokal sumber Parquet",
    )
    parser.add_argument(
        "--export-dir",
        default="/opt/jobs",
        help="Direktori tujuan folder out_* CSV",
    )
    parser.add_argument("--master", default=None, help="Opsional Spark master URL")
    args = parser.parse_args()

    storage_base = args.storage_base.rstrip("/")
    export_dir = args.export_dir.rstrip("/\\")

    builder = SparkSession.builder.appName("UAS-Ambil-Hasil-CSV")
    if args.master:
        builder = builder.master(args.master)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    try:
        for parquet_name, out_folder in DATASETS.items():
            src = f"{storage_base}/output/{parquet_name}"
            dst = os.path.join(export_dir, out_folder)
            df = spark.read.parquet(src)
            df.coalesce(1).write.option("header", True).mode("overwrite").csv(dst)
            print(f"[OK] {src} -> {dst} ({df.count()} baris)")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
