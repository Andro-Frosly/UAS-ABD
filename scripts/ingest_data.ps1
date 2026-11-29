<#
.SYNOPSIS
    Melakukan ingest dataset mentah dari ./data ke HDFS /user/hadoop/raw secara aman & idempoten.
#>
$ErrorActionPreference = "Stop"
$RootDir = Split-Path -Parent $PSScriptRoot
Push-Location $RootDir

try {
    $localFile = Join-Path $RootDir "data\ecommerce_dataset_+1m.csv"
    if (-not (Test-Path $localFile)) {
        throw "Dataset tidak ditemukan: $localFile"
    }

    Write-Host "=== Membuat direktori HDFS /user/hadoop/raw ===" -ForegroundColor Cyan
    docker compose exec -T namenode hdfs dfs -mkdir -p /user/hadoop/raw
    if ($LASTEXITCODE -ne 0) { throw "Gagal membuat direktori HDFS." }

    Write-Host "=== Mengunggah ecommerce_dataset_+1m.csv ke HDFS ===" -ForegroundColor Cyan
    docker compose exec -T namenode hdfs dfs -put -f /data/ecommerce_dataset_+1m.csv /user/hadoop/raw/
    if ($LASTEXITCODE -ne 0) { throw "Gagal mengunggah dataset ke HDFS." }

    Write-Host "=== Verifikasi file di HDFS ===" -ForegroundColor Cyan
    docker compose exec -T namenode hdfs dfs -ls -h /user/hadoop/raw/
    if ($LASTEXITCODE -ne 0) { throw "Gagal verifikasi file HDFS." }

    Write-Host "[OK] Ingest dataset ke HDFS selesai." -ForegroundColor Green
}
finally {
    Pop-Location
}
