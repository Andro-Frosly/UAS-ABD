<#
.SYNOPSIS
    Bonus 1: Inisialisasi schema Cassandra, tulis hasil Spark Batch ke Cassandra, dan verifikasi CQL.
#>
$ErrorActionPreference = "Stop"
Set-Location (Split-Path -Parent $PSScriptRoot)

Write-Host "=== [1/3] Inisialisasi Keyspace & Tabel Cassandra ===" -ForegroundColor Cyan
docker compose exec -T cassandra cqlsh -f /opt/cassandra_init/init.cql
if ($LASTEXITCODE -ne 0) { exit 1 }

Write-Host "=== [2/3] Menulis Hasil Spark Batch Parquet -> Cassandra ===" -ForegroundColor Cyan
docker compose exec -T spark-master /opt/spark/bin/spark-submit `
    --master spark://spark-master:7077 `
    --driver-memory 512m `
    --executor-memory 768m `
    --total-executor-cores 2 `
    --conf spark.jars.ivy=/tmp/.ivy2 `
    --conf spark.cassandra.connection.timeoutMS=30000 `
    --conf "spark.driver.extraJavaOptions=-Ddatastax-java-driver.advanced.connection.init-query-timeout=30s" `
    --packages com.datastax.spark:spark-cassandra-connector_2.12:3.5.1 `
    /opt/jobs/save_batch_to_cassandra.py
if ($LASTEXITCODE -ne 0) { exit 1 }

Write-Host "=== [3/3] Verifikasi Data di Cassandra via CQL ===" -ForegroundColor Cyan
docker compose exec -T cassandra cqlsh -e "SELECT category, completed_transaction_count, completed_sales_usd, reported_profit_usd FROM uas_ecommerce.batch_category_profitability; SELECT country, completed_sales_usd, return_rate_pct, cancellation_rate_pct FROM uas_ecommerce.batch_country_performance; SELECT order_year, year_month, completed_sales_usd, is_partial_month FROM uas_ecommerce.batch_monthly_sales_trend WHERE order_year = 2025; SELECT order_status, record_count, record_share_pct FROM uas_ecommerce.batch_order_status_summary;"
if ($LASTEXITCODE -ne 0) { exit 1 }

Write-Host "[OK] Bonus Cassandra selesai diverifikasi." -ForegroundColor Green
