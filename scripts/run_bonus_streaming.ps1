<#
.SYNOPSIS
    Menyiapkan topic Kafka, mengirim >=100.000 event JSON Lines, dan menjalankan Spark Structured Streaming ke Cassandra.
#>
param(
    [int]$EventLimit = 120000
)

$ErrorActionPreference = "Stop"
$RootDir = Split-Path -Parent $PSScriptRoot
Push-Location $RootDir

try {
    Write-Host "=== [1/4] Membuat Topic Kafka 'ecommerce_events' (3 partitions) ===" -ForegroundColor Cyan
    docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh `
        --create --if-not-exists `
        --topic ecommerce_events `
        --bootstrap-server kafka:9092 `
        --partitions 3 --replication-factor 1
    if ($LASTEXITCODE -ne 0) { throw "Gagal membuat topic Kafka." }

    Write-Host "=== [2/4] Inisialisasi Schema Cassandra ===" -ForegroundColor Cyan
    docker compose exec -T cassandra cqlsh -f /opt/cassandra_init/init.cql

    Write-Host "=== [3/4] Mengirim $EventLimit Event JSON Lines ke Kafka ===" -ForegroundColor Cyan
    python jobs/kafka_producer.py --input data/ecommerce_dataset_+1m.csv --limit $EventLimit --replay-mode sequential | `
        docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka:9092 --topic ecommerce_events
    if ($LASTEXITCODE -ne 0) { throw "Gagal mengirim event ke Kafka." }

    Write-Host "=== [4/4] Menjalankan Spark Structured Streaming -> Cassandra ===" -ForegroundColor Cyan
    Write-Host "Tekan Ctrl+C setelah micro-batch selesai memproses seluruh offset." -ForegroundColor Yellow
    docker compose exec -T spark-master /opt/spark/bin/spark-submit `
        --master spark://spark-master:7077 `
        --driver-memory 512m `
        --total-executor-cores 1 `
        --executor-memory 768m `
        --conf spark.jars.ivy=/tmp/.ivy2 `
        --conf spark.sql.shuffle.partitions=8 `
        --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.9,com.datastax.spark:spark-cassandra-connector_2.12:3.5.1 `
        /opt/jobs/streaming.py
}
finally {
    Pop-Location
}
