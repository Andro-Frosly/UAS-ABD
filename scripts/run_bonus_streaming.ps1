<#
.SYNOPSIS
    Bonus 2: Siapkan topic Kafka, kirim >=100.000 event JSON Lines, dan jalankan Spark Structured Streaming -> Cassandra.
    Gunakan -LiveDemo untuk simulasi aliran bertahap (reset state 0 -> 120.000 sambil memantau Dashboard real-time).
#>
param(
    [int]$EventLimit = 120000,
    [switch]$LiveDemo
)

$ErrorActionPreference = "Stop"
$RepoRoot = Split-Path -Parent $PSScriptRoot
Set-Location $RepoRoot

if ($LiveDemo) {
    Write-Host "=== [LiveDemo] Reset Topic Kafka, Checkpoint HDFS, & Tabel Streaming Cassandra ===" -ForegroundColor Yellow
    docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --delete --if-exists --topic ecommerce_events --bootstrap-server kafka:9092 | Out-Null
    for ($i = 0; $i -lt 10; $i++) {
        $topics = docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --list --bootstrap-server kafka:9092 2>$null
        if (-not ($topics -match "^ecommerce_events$")) { break }
        Start-Sleep -Seconds 1
    }
    docker compose exec -T namenode hdfs dfs -rm -r -f /user/hadoop/checkpoint/streaming_ecommerce | Out-Null
}

Write-Host "=== [1/4] Membuat Topic Kafka 'ecommerce_events' (3 partitions) ===" -ForegroundColor Cyan
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh `
    --create --if-not-exists `
    --topic ecommerce_events `
    --bootstrap-server kafka:9092 `
    --partitions 3 --replication-factor 1
if ($LASTEXITCODE -ne 0) { exit 1 }

Write-Host "=== [2/4] Inisialisasi Schema Cassandra ===" -ForegroundColor Cyan
docker compose exec -T cassandra cqlsh -f /opt/cassandra_init/init.cql
if ($LASTEXITCODE -ne 0) { exit 1 }

if ($LiveDemo) {
    docker compose exec -T cassandra cqlsh -e "TRUNCATE uas_ecommerce.streaming_category_per_minute;"
    if ($LASTEXITCODE -ne 0) { exit 1 }

    Write-Host "=== [3/4] Menjalankan Producer Bertahap ($EventLimit Event JSON Lines) di Background ===" -ForegroundColor Cyan
    $producerCmd = "Set-Location '$RepoRoot'; python jobs/kafka_producer.py --input data/ecommerce_dataset_+1m.csv --limit $EventLimit --replay-mode sequential --initial-delay 10 --throttle-every 5000 --sleep-sec 0.6 | docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka:9092 --topic ecommerce_events"
    $producerJob = Start-Job -ScriptBlock { param($cmd) Invoke-Expression $cmd } -ArgumentList $producerCmd
} else {
    Write-Host "=== [3/4] Mengirim $EventLimit Event JSON Lines ke Kafka ===" -ForegroundColor Cyan
    python jobs/kafka_producer.py --input data/ecommerce_dataset_+1m.csv --limit $EventLimit --replay-mode sequential | `
        docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka:9092 --topic ecommerce_events
    if ($LASTEXITCODE -ne 0) { exit 1 }
}

Write-Host "=== [4/4] Menjalankan Spark Structured Streaming -> Cassandra ===" -ForegroundColor Cyan
Write-Host "Tekan Ctrl+C setelah micro-batch selesai memproses seluruh offset." -ForegroundColor Yellow
try {
    docker compose exec -T spark-master /opt/spark/bin/spark-submit `
        --master spark://spark-master:7077 `
        --driver-memory 512m `
        --total-executor-cores 1 `
        --executor-memory 768m `
        --conf spark.jars.ivy=/tmp/.ivy2 `
        --conf spark.sql.shuffle.partitions=8 `
        --conf spark.cassandra.connection.timeoutMS=30000 `
        --conf "spark.driver.extraJavaOptions=-Ddatastax-java-driver.advanced.connection.init-query-timeout=30s" `
        --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.9,com.datastax.spark:spark-cassandra-connector_2.12:3.5.1 `
        /opt/jobs/streaming.py --trigger-interval "2 seconds"
} finally {
    if ($LiveDemo -and $producerJob) {
        Stop-Job -Job $producerJob -ErrorAction SilentlyContinue
        Remove-Job -Job $producerJob -Force -ErrorAction SilentlyContinue
    }
}
