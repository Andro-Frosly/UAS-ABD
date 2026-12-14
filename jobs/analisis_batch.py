#!/usr/bin/env python3
"""Pipeline Batch Apache Spark — Global E-Commerce Big Data Analytics.

Tahapan:
1. Membaca data mentah CSV dari HDFS menggunakan explicit schema.
2. Melakukan data cleaning & perlindungan privasi (menghapus PII customer_id, customer_name).
3. Menyimpan clean dataset ke HDFS Parquet (terpartisi menurut order_year).
4. Membentuk dua dataset logis: All Valid Transactions & Completed Transactions.
5. Menjalankan 5 analisis bisnis (DataFrame API + Spark SQL) dan menyimpan ke HDFS Parquet.
6. Mencatat metrik eksekusi dan rekonsiliasi jumlah baris serta nilai finansial.
"""

import argparse
import json
import os
import sys
import time
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType


def build_ecommerce_schema() -> StructType:
    """Mendefinisikan schema eksplisit 62 kolom sesuai dataset e-commerce."""
    return StructType([
        StructField("order_id", StringType(), True),
        StructField("order_date", StringType(), True),
        StructField("order_year", IntegerType(), True),
        StructField("order_month", IntegerType(), True),
        StructField("order_day", IntegerType(), True),
        StructField("order_hour", IntegerType(), True),
        StructField("order_minute", IntegerType(), True),
        StructField("order_second", IntegerType(), True),
        StructField("is_weekend", StringType(), True),
        StructField("order_status", StringType(), True),
        StructField("return_reason", StringType(), True),
        StructField("customer_id", StringType(), True),
        StructField("customer_name", StringType(), True),
        StructField("gender", StringType(), True),
        StructField("age", IntegerType(), True),
        StructField("customer_segment", StringType(), True),
        StructField("country", StringType(), True),
        StructField("city", StringType(), True),
        StructField("customer_loyalty_score", DoubleType(), True),
        StructField("total_orders_by_customer", IntegerType(), True),
        StructField("account_creation_date", StringType(), True),
        StructField("product_id", StringType(), True),
        StructField("product_name", StringType(), True),
        StructField("category", StringType(), True),
        StructField("sub_category", StringType(), True),
        StructField("brand", StringType(), True),
        StructField("product_rating_avg", DoubleType(), True),
        StructField("product_reviews_count", IntegerType(), True),
        StructField("stock_quantity", IntegerType(), True),
        StructField("unit_price_usd", DoubleType(), True),
        StructField("quantity", IntegerType(), True),
        StructField("discount_percent", IntegerType(), True),
        StructField("discount_amount_usd", DoubleType(), True),
        StructField("total_price_usd", DoubleType(), True),
        StructField("cost_usd", DoubleType(), True),
        StructField("profit_usd", DoubleType(), True),
        StructField("tax_usd", DoubleType(), True),
        StructField("currency", StringType(), True),
        StructField("payment_method", StringType(), True),
        StructField("payment_status", StringType(), True),
        StructField("installment_plan", StringType(), True),
        StructField("shipping_method", StringType(), True),
        StructField("shipping_cost_usd", DoubleType(), True),
        StructField("delivery_days", IntegerType(), True),
        StructField("shipping_country", StringType(), True),
        StructField("warehouse_location", StringType(), True),
        StructField("delivery_status", StringType(), True),
        StructField("rating", IntegerType(), True),
        StructField("review_sentiment", StringType(), True),
        StructField("customer_feedback", StringType(), True),
        StructField("coupon_used", StringType(), True),
        StructField("coupon_code", StringType(), True),
        StructField("campaign_source", StringType(), True),
        StructField("device_type", StringType(), True),
        StructField("traffic_source", StringType(), True),
        StructField("session_duration_minutes", DoubleType(), True),
        StructField("pages_visited", IntegerType(), True),
        StructField("abandoned_cart_before", StringType(), True),
        StructField("fraud_risk_score", DoubleType(), True),
        StructField("profit_margin_percent", DoubleType(), True),
        StructField("order_priority", StringType(), True),
        StructField("support_ticket_created", StringType(), True),
    ])


VALID_STATUSES = ["Completed", "Returned", "Pending", "Cancelled", "Processing"]
PII_COLUMNS = ["customer_id", "customer_name"]


def clean_and_protect_data(raw_df):
    """Membersihkan dataset, memvalidasi tipe/aturan bisnis, dan menghapus PII."""
    # 1. Deduplikasi baris identik penuh SEBELUM menghapus PII agar transaksi berbeda pelanggan tidak ikut terbuang
    #    (tidak memakai dropDuplicates(['order_id']) karena ada 8.140 ID collision sah)
    dedup_df = raw_df.dropDuplicates()

    # 2. Hapus pengenal langsung pelanggan sebelum penyimpanan ke lapisan clean
    no_pii_df = dedup_df.drop(*PII_COLUMNS)

    # 3. Normalisasi spasi pada dimensi kategorikal utama
    normalized_df = no_pii_df
    for text_col in ("category", "country", "order_status", "return_reason"):
        normalized_df = normalized_df.withColumn(text_col, F.trim(F.col(text_col)))

    cleaned_df = (
        normalized_df.withColumn("order_timestamp", F.to_timestamp(F.col("order_date")))
        .withColumn("order_date_only", F.to_date(F.col("order_timestamp")))
        .withColumn("year_month", F.date_format(F.col("order_timestamp"), "yyyy-MM"))
        .dropna(
            subset=[
                "order_timestamp",
                "order_date_only",
                "category",
                "country",
                "order_status",
                "total_price_usd",
                "cost_usd",
                "profit_usd",
                "quantity",
            ]
        )
        .filter(
            (F.col("quantity") > 0)
            & (F.col("total_price_usd") > 0)
            & (F.col("cost_usd") >= 0)
            & (F.col("profit_usd") >= 0)
            & (F.col("order_status").isin(VALID_STATUSES))
        )
    )
    return cleaned_df


def save_output(df, output_base: str, parquet_name: str, csv_folder: str, local_export_dir: str = None):
    """Simpan hasil analisis ke HDFS Parquet (default) atau ekspor CSV lokal saat uji Windows tanpa HDFS."""
    if local_export_dir:
        out_dir = os.path.join(local_export_dir, csv_folder)
        os.makedirs(out_dir, exist_ok=True)
        for existing in os.listdir(out_dir):
            if existing.endswith(".csv") or existing.startswith("._") or existing == "_SUCCESS":
                try:
                    os.remove(os.path.join(out_dir, existing))
                except OSError:
                    pass
        pdf = df.toPandas()
        pdf.to_csv(os.path.join(out_dir, "part-00000-spark-validated.csv"), index=False)
        return pdf.to_dict(orient="records")
    df.write.mode("overwrite").parquet(f"{output_base}/{parquet_name}")
    return [r.asDict() for r in df.collect()]


def run_analyses(spark: SparkSession, all_valid_df, output_base: str, local_export_dir: str = None) -> dict:
    """Menjalankan 5 analisis bisnis dan menyimpan hasil ke Parquet (atau CSV uji lokal)."""
    completed_df = all_valid_df.filter(F.col("order_status") == "Completed")
    all_valid_df.createOrReplaceTempView("all_valid_transactions")
    completed_df.createOrReplaceTempView("completed_transactions")

    # 1. Analysis 1: Category Profitability (DataFrame API - Completed Transactions)
    category_prof = (
        completed_df.groupBy("category")
        .agg(
            F.count("*").alias("completed_transaction_count"),
            F.round(F.sum("total_price_usd"), 2).alias("completed_sales_usd"),
            F.round(F.sum("profit_usd"), 2).alias("reported_profit_usd"),
            F.round(F.avg("profit_usd"), 2).alias("avg_profit_usd"),
            F.round(
                F.when(F.sum("total_price_usd") > 0, (F.sum("profit_usd") / F.sum("total_price_usd")) * 100).otherwise(0.0),
                2,
            ).alias("weighted_profit_margin_pct"),
        )
        .orderBy(F.col("reported_profit_usd").desc())
    )
    r_cat = save_output(category_prof, output_base, "category_profitability", "out_kategori", local_export_dir)

    # 2. Analysis 2: Country Market Performance (DataFrame API - All Valid + Completed)
    total_completed_sales_row = completed_df.agg(F.sum("total_price_usd").alias("tot")).collect()[0]
    total_completed_sales = float(total_completed_sales_row["tot"] or 0.0)

    country_perf = (
        all_valid_df.groupBy("country")
        .agg(
            F.count("*").alias("total_valid_records"),
            F.sum(F.when(F.col("order_status") == "Completed", 1).otherwise(0)).alias("completed_transaction_count"),
            F.sum(F.when(F.col("order_status") == "Returned", 1).otherwise(0)).alias("returned_records"),
            F.sum(F.when(F.col("order_status") == "Cancelled", 1).otherwise(0)).alias("cancelled_records"),
            F.round(
                F.sum(F.when(F.col("order_status") == "Completed", F.col("total_price_usd")).otherwise(0.0)), 2
            ).alias("completed_sales_usd"),
            F.round(
                F.avg(F.when(F.col("order_status") == "Completed", F.col("total_price_usd"))), 2
            ).alias("avg_completed_transaction_value_usd"),
            F.round(
                F.sum(F.when(F.col("order_status") == "Completed", F.col("profit_usd")).otherwise(0.0)), 2
            ).alias("reported_profit_usd"),
        )
        .withColumn("return_rate_pct", F.round((F.col("returned_records") / F.col("total_valid_records")) * 100, 2))
        .withColumn("cancellation_rate_pct", F.round((F.col("cancelled_records") / F.col("total_valid_records")) * 100, 2))
        .withColumn(
            "sales_share_pct",
            F.round(
                F.when(F.lit(total_completed_sales) > 0, (F.col("completed_sales_usd") / F.lit(total_completed_sales)) * 100).otherwise(0.0),
                2,
            ),
        )
        .orderBy(F.col("completed_sales_usd").desc())
    )
    r_cnt = save_output(country_perf, output_base, "country_performance", "out_negara", local_export_dir)

    # 3. Analysis 3: Monthly Sales Trend (Spark SQL - Completed Transactions + Partial Month Flag)
    monthly_trend = spark.sql("""
        WITH monthly AS (
            SELECT
                year_month,
                COUNT(*) AS completed_transaction_count,
                ROUND(SUM(total_price_usd), 2) AS completed_sales_usd,
                ROUND(SUM(profit_usd), 2) AS reported_profit_usd,
                COUNT(DISTINCT order_date_only) AS active_days,
                DAYOFMONTH(LAST_DAY(MIN(order_date_only))) AS days_in_month
            FROM completed_transactions
            GROUP BY year_month
        ),
        flagged AS (
            SELECT
                year_month,
                completed_transaction_count,
                completed_sales_usd,
                reported_profit_usd,
                active_days,
                days_in_month,
                (active_days < days_in_month) AS is_partial_month,
                CONCAT(CAST(active_days AS STRING), '/', CAST(days_in_month AS STRING), ' days') AS period_coverage,
                LAG(completed_sales_usd) OVER (ORDER BY year_month ASC) AS prev_sales_usd,
                LAG(active_days < days_in_month) OVER (ORDER BY year_month ASC) AS prev_is_partial
            FROM monthly
        )
        SELECT
            year_month,
            completed_transaction_count,
            completed_sales_usd,
            reported_profit_usd,
            active_days,
            days_in_month,
            is_partial_month,
            period_coverage,
            CASE
                WHEN prev_sales_usd IS NULL OR is_partial_month = true OR prev_is_partial = true THEN NULL
                ELSE ROUND(((completed_sales_usd - prev_sales_usd) / prev_sales_usd) * 100, 2)
            END AS mom_sales_growth_pct
        FROM flagged
        ORDER BY year_month ASC
    """)
    r_trn = save_output(monthly_trend, output_base, "monthly_sales_trend", "out_tren", local_export_dir)

    # 4. Analysis 4: Return & Cancellation Analysis (Spark SQL - All Valid Transactions)
    ret_cancel_cat = spark.sql("""
        SELECT
            category,
            COUNT(*) AS total_eligible_records,
            SUM(CASE WHEN order_status = 'Completed' THEN 1 ELSE 0 END) AS completed_records,
            SUM(CASE WHEN order_status = 'Returned' THEN 1 ELSE 0 END) AS returned_records,
            SUM(CASE WHEN order_status = 'Cancelled' THEN 1 ELSE 0 END) AS cancelled_records,
            SUM(CASE WHEN order_status = 'Pending' THEN 1 ELSE 0 END) AS pending_records,
            SUM(CASE WHEN order_status = 'Processing' THEN 1 ELSE 0 END) AS processing_records,
            ROUND(SUM(CASE WHEN order_status = 'Returned' THEN 1 ELSE 0 END) * 100.0 / COUNT(*), 2) AS return_rate_pct,
            ROUND(SUM(CASE WHEN order_status = 'Cancelled' THEN 1 ELSE 0 END) * 100.0 / COUNT(*), 2) AS cancellation_rate_pct,
            ROUND(SUM(CASE WHEN order_status = 'Completed' THEN 1 ELSE 0 END) * 100.0 / COUNT(*), 2) AS completion_rate_pct,
            ROUND(SUM(CASE WHEN order_status != 'Completed' THEN total_price_usd ELSE 0 END), 2) AS non_completed_sales_value_usd,
            ROUND(SUM(CASE WHEN order_status != 'Completed' THEN profit_usd ELSE 0 END), 2) AS non_completed_profit_value_usd
        FROM all_valid_transactions
        GROUP BY category
        ORDER BY return_rate_pct DESC, cancellation_rate_pct DESC
    """)
    r_ret_cat = save_output(ret_cancel_cat, output_base, "return_cancellation_by_category", "out_retur_kategori", local_export_dir)

    return_reasons = spark.sql("""
        WITH ret AS (
            SELECT
                COALESCE(NULLIF(TRIM(return_reason), ''), 'Unknown') AS return_reason,
                total_price_usd
            FROM all_valid_transactions
            WHERE order_status = 'Returned'
        ),
        tot AS (
            SELECT COUNT(*) AS total_ret FROM ret
        )
        SELECT
            r.return_reason,
            COUNT(*) AS returned_records,
            ROUND(COUNT(*) * 100.0 / MAX(t.total_ret), 2) AS return_share_pct,
            ROUND(SUM(r.total_price_usd), 2) AS returned_sales_value_usd
        FROM ret r
        CROSS JOIN tot t
        GROUP BY r.return_reason
        ORDER BY returned_records DESC
    """)
    r_ret_rsn = save_output(return_reasons, output_base, "return_reason_distribution", "out_alasan_retur", local_export_dir)

    # 5. Analysis 5: Profit Margin Analysis (Spark SQL - Completed Transactions)
    profit_margin = spark.sql("""
        SELECT
            category,
            COUNT(*) AS completed_transaction_count,
            ROUND(SUM(total_price_usd), 2) AS completed_sales_usd,
            ROUND(SUM(cost_usd), 2) AS total_cost_usd,
            ROUND(SUM(profit_usd), 2) AS reported_profit_usd,
            ROUND(SUM(profit_usd) * 100.0 / NULLIF(SUM(total_price_usd), 0), 2) AS weighted_profit_margin_pct,
            ROUND(AVG(profit_margin_percent), 2) AS simple_avg_margin_pct,
            ROUND(
                (SUM(profit_usd) * 100.0 / NULLIF(SUM(total_price_usd), 0)) - AVG(profit_margin_percent),
                2
            ) AS margin_spread_pct
        FROM completed_transactions
        GROUP BY category
        ORDER BY weighted_profit_margin_pct DESC
    """)
    r_margin = save_output(profit_margin, output_base, "profit_margin_analysis", "out_margin", local_export_dir)

    # 6. Executive Summary & Order Status Reconciliation (Spark SQL)
    exec_summary = spark.sql("""
        SELECT
            COUNT(*) AS total_valid_records,
            SUM(CASE WHEN order_status = 'Completed' THEN 1 ELSE 0 END) AS completed_transactions,
            SUM(CASE WHEN order_status = 'Returned' THEN 1 ELSE 0 END) AS returned_records,
            SUM(CASE WHEN order_status = 'Cancelled' THEN 1 ELSE 0 END) AS cancelled_records,
            SUM(CASE WHEN order_status = 'Pending' THEN 1 ELSE 0 END) AS pending_records,
            SUM(CASE WHEN order_status = 'Processing' THEN 1 ELSE 0 END) AS processing_records,
            ROUND(SUM(CASE WHEN order_status = 'Completed' THEN total_price_usd ELSE 0 END), 2) AS completed_sales_usd,
            ROUND(SUM(total_price_usd), 2) AS all_valid_sales_usd,
            ROUND(SUM(CASE WHEN order_status != 'Completed' THEN total_price_usd ELSE 0 END), 2) AS excluded_non_completed_sales_usd,
            ROUND(SUM(CASE WHEN order_status = 'Completed' THEN profit_usd ELSE 0 END), 2) AS completed_profit_usd,
            ROUND(SUM(profit_usd), 2) AS all_valid_profit_usd,
            ROUND(SUM(CASE WHEN order_status != 'Completed' THEN profit_usd ELSE 0 END), 2) AS excluded_non_completed_profit_usd,
            ROUND(
                SUM(CASE WHEN order_status = 'Completed' THEN profit_usd ELSE 0 END) * 100.0 /
                NULLIF(SUM(CASE WHEN order_status = 'Completed' THEN total_price_usd ELSE 0 END), 0),
                2
            ) AS weighted_profit_margin_pct,
            ROUND(SUM(CASE WHEN order_status = 'Returned' THEN 1 ELSE 0 END) * 100.0 / COUNT(*), 2) AS overall_return_rate_pct,
            ROUND(SUM(CASE WHEN order_status = 'Cancelled' THEN 1 ELSE 0 END) * 100.0 / COUNT(*), 2) AS overall_cancellation_rate_pct
        FROM all_valid_transactions
    """)
    r_exec = save_output(exec_summary, output_base, "executive_summary", "out_ringkasan_eksekutif", local_export_dir)

    order_status_summary = spark.sql("""
        WITH tot AS (SELECT COUNT(*) AS n FROM all_valid_transactions)
        SELECT
            a.order_status,
            COUNT(*) AS record_count,
            ROUND(COUNT(*) * 100.0 / MAX(t.n), 2) AS record_share_pct,
            ROUND(SUM(a.total_price_usd), 2) AS nominal_sales_value_usd,
            ROUND(SUM(a.profit_usd), 2) AS nominal_profit_value_usd
        FROM all_valid_transactions a
        CROSS JOIN tot t
        GROUP BY a.order_status
        ORDER BY record_count DESC
    """)
    r_status = save_output(order_status_summary, output_base, "order_status_summary", "out_status_pesanan", local_export_dir)

    return {
        "category_profitability": r_cat,
        "country_performance": r_cnt,
        "monthly_sales_trend": r_trn,
        "return_cancellation_by_category": r_ret_cat,
        "return_reason_distribution": r_ret_rsn,
        "profit_margin_analysis": r_margin,
        "executive_summary": r_exec,
        "order_status_summary": r_status,
    }


def main():
    parser = argparse.ArgumentParser(description="Spark Batch Analytics Pipeline - Global E-Commerce")
    parser.add_argument(
        "--storage-base",
        default=os.environ.get("HDFS_BASE", "hdfs://namenode:8020/user/hadoop"),
        help="Base URI HDFS atau direktori lokal untuk clean & output Parquet",
    )
    parser.add_argument(
        "--input",
        default=None,
        help="Path CSV mentah (default: <storage-base>/raw/ecommerce_dataset_+1m.csv)",
    )
    parser.add_argument(
        "--master",
        default=None,
        help="Opsional Spark master URL (default mengikuti spark-submit)",
    )
    parser.add_argument(
        "--metrics-out",
        default=None,
        help="Opsional path JSON untuk menyimpan ringkasan metrik eksekusi",
    )
    parser.add_argument(
        "--local-export-only",
        default=None,
        help="Mode fallback uji Windows lokal: lewati Hadoop FileOutputCommitter dan ekspor CSV agregasi kecil langsung ke direktori ini",
    )
    args = parser.parse_args()

    storage_base = args.storage_base.rstrip("/")
    input_path = args.input or f"{storage_base}/raw/ecommerce_dataset_+1m.csv"
    clean_path = f"{storage_base}/clean/data_bersih"
    output_base = f"{storage_base}/output"

    t0 = time.time()
    builder = (
        SparkSession.builder.appName("UAS-Analisis-Ecommerce-Batch-V2")
        .config("spark.sql.session.timeZone", "UTC")
    )
    if args.master:
        builder = builder.master(args.master)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    try:
        print(f"=== [1/4] MEMBACA DATA MENTAH: {input_path} ===")
        raw_df = (
            spark.read.option("header", True)
            .schema(build_ecommerce_schema())
            .csv(input_path)
        )
        raw_count = raw_df.count()
        print(f"Jumlah baris mentah: {raw_count:,}")

        print("=== [2/4] PEMBERSIHAN DATA & PROTEKSI PRIVASI (DROP PII) ===")
        cleaned_df = clean_and_protect_data(raw_df)
        clean_count = cleaned_df.count()
        dropped_count = raw_count - clean_count
        print(f"Jumlah baris valid setelah cleaning: {clean_count:,} (disaring: {dropped_count:,})")

        # Verifikasi bahwa kolom PII tidak ada di layer clean
        assert all(c not in cleaned_df.columns for c in PII_COLUMNS), "Kolom PII masih ada!"

        if args.local_export_only:
            print(f"[INFO] Mode --local-export-only aktif: melewati penulisan Parquet HDFS ke {clean_path}")
            all_valid_df = cleaned_df
        else:
            cleaned_df.write.mode("overwrite").partitionBy("order_year").parquet(clean_path)
            print(f"Clean Parquet tersimpan di: {clean_path}")
            all_valid_df = spark.read.parquet(clean_path)

        print("=== [3/4] MENJALANKAN 5 ANALISIS BISNIS SPARK (DataFrame API & Spark SQL) ===")
        results = run_analyses(spark, all_valid_df, output_base, local_export_dir=args.local_export_only)

        exec_row = results["executive_summary"][0]
        print("\n--- RINGKASAN EKSEKUTIF ---")
        for k, v in exec_row.items():
            print(f"  {k}: {v}")

        elapsed = round(time.time() - t0, 2)
        print(f"\n=== [4/4] PIPELINE SELESAI DALAM {elapsed} DETIK ===")

        if args.metrics_out:
            os.makedirs(os.path.dirname(args.metrics_out), exist_ok=True)
            payload = {
                "execution_time_sec": elapsed,
                "input_path": input_path,
                "clean_path": clean_path,
                "output_base": output_base,
                "raw_count": raw_count,
                "clean_count": clean_count,
                "dropped_count": dropped_count,
                "executive_summary": exec_row,
            }
            with open(args.metrics_out, "w", encoding="utf-8") as f:
                json.dump(payload, f, indent=2, default=str)
    except Exception as exc:
        print(f"[ERROR] Pipeline gagal: {exc}", file=sys.stderr)
        raise
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
