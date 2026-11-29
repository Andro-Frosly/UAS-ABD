<#
.SYNOPSIS
    Menjalankan pipeline Spark Batch (analisis_batch.py) pada klaster Spark Standalone.
#>
$ErrorActionPreference = "Stop"
$RootDir = Split-Path -Parent $PSScriptRoot
Push-Location $RootDir

try {
    Write-Host "=== Menjalankan Spark Batch Pipeline (analisis_batch.py) ===" -ForegroundColor Cyan
    docker compose exec -T spark-master /opt/spark/bin/spark-submit `
        --master spark://spark-master:7077 `
        --driver-memory 512m `
        --executor-memory 1g `
        --total-executor-cores 2 `
        /opt/jobs/analisis_batch.py
    if ($LASTEXITCODE -ne 0) { throw "Spark batch job gagal." }

    Write-Host "=== Verifikasi Parquet di HDFS ===" -ForegroundColor Cyan
    docker compose exec -T namenode hdfs dfs -ls -h /user/hadoop/clean /user/hadoop/output
    Write-Host "[OK] Spark batch pipeline selesai." -ForegroundColor Green
}
finally {
    Pop-Location
}
