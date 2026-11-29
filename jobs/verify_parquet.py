#!/usr/bin/env python3
"""Verifikasi read-back Clean Parquet dan seluruh 8 Output Parquet di HDFS."""

from pyspark.sql import SparkSession

HDFS_BASE = "hdfs://namenode:8020/user/hadoop"
OUTPUT_TABLES = [
    "category_profitability",
    "country_performance",
    "monthly_sales_trend",
    "return_cancellation_by_category",
    "return_reason_distribution",
    "profit_margin_analysis",
    "executive_summary",
    "order_status_summary",
]


def main():
    spark = SparkSession.builder.appName("UAS-Verify-HDFS-Parquet").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    try:
        clean_df = spark.read.parquet(f"{HDFS_BASE}/clean/data_bersih")
        clean_cnt = clean_df.count()
        has_pii = ("customer_id" in clean_df.columns) or ("customer_name" in clean_df.columns)
        print(f"Clean Parquet row count: {clean_cnt}")
        print(f"Clean Parquet columns: {len(clean_df.columns)}")
        print(f"Has PII (customer_id/customer_name): {has_pii}")
        clean_df.groupBy("order_year").count().orderBy("order_year").show()
        assert clean_cnt == 1_000_123, f"Expected 1000123, got {clean_cnt}"
        assert not has_pii, "PII columns found in clean Parquet!"

        for tbl in OUTPUT_TABLES:
            df_out = spark.read.parquet(f"{HDFS_BASE}/output/{tbl}")
            cnt = df_out.count()
            print(f"[PARQUET OK] {tbl}: {cnt} rows | cols={len(df_out.columns)}")
            assert cnt > 0, f"Empty output table: {tbl}"
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
