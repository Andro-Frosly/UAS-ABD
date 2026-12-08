<#
.SYNOPSIS
    5. Mengekspor hasil agregasi kecil dari HDFS Parquet ke folder jobs/out_* CSV untuk visualisasi.
#>
$ErrorActionPreference = "Stop"
Set-Location (Split-Path -Parent $PSScriptRoot)

Write-Host "=== Mengekspor Hasil Spark Parquet -> CSV (ambil_hasil.py) ===" -ForegroundColor Cyan
docker compose exec -T spark-master /opt/spark/bin/spark-submit `
    --master spark://spark-master:7077 `
    --driver-memory 512m `
    --executor-memory 1g `
    --total-executor-cores 2 `
    /opt/jobs/ambil_hasil.py
if ($LASTEXITCODE -ne 0) { exit 1 }

Write-Host "[OK] Hasil CSV tersedia di jobs/out_*" -ForegroundColor Green
