<#
.SYNOPSIS
    Menyalakan klaster Docker Compose (wajib atau +bonus) dan menunggu seluruh service siap.
#>
param(
    [switch]$WithBonus
)

$ErrorActionPreference = "Stop"
$RootDir = Split-Path -Parent $PSScriptRoot
Push-Location $RootDir

try {
    if ($WithBonus) {
        Write-Host "=== Menyalakan Klaster Wajib + Bonus (Kafka & Cassandra) ===" -ForegroundColor Cyan
        docker compose --profile bonus up -d --build
    } else {
        Write-Host "=== Menyalakan Klaster Wajib (Hadoop + Spark) ===" -ForegroundColor Cyan
        docker compose up -d --build
    }
    if ($LASTEXITCODE -ne 0) { throw "docker compose up gagal." }

    Write-Host "Menunggu HDFS Live Nodes aktif..." -ForegroundColor Yellow
    $ready = $false
    for ($i = 1; $i -le 30; $i++) {
        $report = docker compose exec -T namenode hdfs dfsadmin -report 2>&1 | Out-String
        if ($report -match "Live datanodes \(1\)") {
            $ready = $true
            break
        }
        Start-Sleep -Seconds 3
    }
    if (-not $ready) { throw "Timeout menunggu HDFS Live DataNode = 1." }
    Write-Host "[OK] HDFS Live DataNodes = 1." -ForegroundColor Green

    Write-Host "Menunggu YARN NodeManager aktif..." -ForegroundColor Yellow
    $yarnReady = $false
    for ($i = 1; $i -le 20; $i++) {
        $nodes = docker compose exec -T resourcemanager yarn node -list 2>&1 | Out-String
        if ($nodes -match "Total Nodes:1") {
            $yarnReady = $true
            break
        }
        Start-Sleep -Seconds 3
    }
    if (-not $yarnReady) { throw "Timeout menunggu YARN NodeManager aktif." }
    Write-Host "[OK] YARN NodeManager aktif." -ForegroundColor Green

    if ($WithBonus) {
        Write-Host "Menunggu Cassandra status UN..." -ForegroundColor Yellow
        $casReady = $false
        for ($i = 1; $i -le 40; $i++) {
            $cas = docker compose exec -T cassandra nodetool status 2>&1 | Out-String
            if ($cas -match "^UN\s" -or $cas -match "\nUN\s") {
                $casReady = $true
                break
            }
            Start-Sleep -Seconds 4
        }
        if (-not $casReady) { throw "Timeout menunggu Cassandra status UN." }
        Write-Host "[OK] Cassandra status UN." -ForegroundColor Green
    }

    docker compose ps
    Write-Host "=== Klaster SIAP ===" -ForegroundColor Green
}
finally {
    Pop-Location
}
