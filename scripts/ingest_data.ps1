<#
.SYNOPSIS
    2. Melakukan ingest dataset mentah dari ./data ke HDFS /user/hadoop/raw.
#>
$ErrorActionPreference = "Stop"
Set-Location (Split-Path -Parent $PSScriptRoot)

if (-not (Test-Path "data\ecommerce_dataset_+1m.csv")) {
    Write-Host "[FAIL] Dataset tidak ditemukan: data\ecommerce_dataset_+1m.csv" -ForegroundColor Red
    exit 1
}

Write-Host "=== Membuat direktori HDFS /user/hadoop/raw ===" -ForegroundColor Cyan
docker compose exec -T namenode hdfs dfs -mkdir -p /user/hadoop/raw
if ($LASTEXITCODE -ne 0) { exit 1 }

Write-Host "=== Mengunggah ecommerce_dataset_+1m.csv ke HDFS ===" -ForegroundColor Cyan
docker compose exec -T namenode hdfs dfs -put -f /data/ecommerce_dataset_+1m.csv /user/hadoop/raw/
if ($LASTEXITCODE -ne 0) { exit 1 }

Write-Host "=== Verifikasi file di HDFS ===" -ForegroundColor Cyan
docker compose exec -T namenode hdfs dfs -ls -h /user/hadoop/raw/
if ($LASTEXITCODE -ne 0) { exit 1 }

Write-Host "[OK] Ingest dataset ke HDFS selesai." -ForegroundColor Green
