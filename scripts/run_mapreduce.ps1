<#
.SYNOPSIS
    3. Menjalankan MapReduce Pi bawaan Hadoop dan Hadoop Streaming Python pada dataset e-commerce.
#>
$ErrorActionPreference = "Stop"
Set-Location (Split-Path -Parent $PSScriptRoot)

Write-Host "=== [1/2] Uji MapReduce Bawaan Hadoop: Pi (10 maps, 15 samples) ===" -ForegroundColor Cyan
docker compose exec -T resourcemanager yarn jar /opt/hadoop/share/hadoop/mapreduce/hadoop-mapreduce-examples-3.4.2.jar pi 10 15
if ($LASTEXITCODE -ne 0) { exit 1 }

Write-Host "=== [2/2] Uji MapReduce Hadoop Streaming pada Dataset E-Commerce ===" -ForegroundColor Cyan
docker compose exec -T namenode hdfs dfs -rm -r -f /user/hadoop/output/mapreduce_category_count | Out-Null

docker compose exec -T resourcemanager bash /opt/jobs/run_streaming_mr.sh
if ($LASTEXITCODE -ne 0) { exit 1 }

Write-Host "=== Output MapReduce Category Count dari HDFS ===" -ForegroundColor Cyan
docker compose exec -T namenode hdfs dfs -cat /user/hadoop/output/mapreduce_category_count/part-*
Write-Host "[OK] Kedua job MapReduce berhasil." -ForegroundColor Green
