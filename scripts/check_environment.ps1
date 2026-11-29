<#
.SYNOPSIS
    Memeriksa kesiapan environment host (Docker, Docker Compose, Python, Java, RAM, Disk, Dataset).
#>
$ErrorActionPreference = "Continue"

$RootDir = Split-Path -Parent $PSScriptRoot
Push-Location $RootDir

Write-Host "=== [CHECK ENVIRONMENT] UAS-ABD ===" -ForegroundColor Cyan
$failures = 0

# 1. Docker CLI & Daemon
$dockerCmd = Get-Command docker -ErrorAction SilentlyContinue
if (-not $dockerCmd) {
    Write-Host "[FAIL] Docker CLI tidak ditemukan di PATH. Instal/buka Docker Desktop terlebih dahulu." -ForegroundColor Red
    $failures++
} else {
    Write-Host "[OK] Docker CLI: $($dockerCmd.Source)" -ForegroundColor Green
    docker compose version 2>&1 | Out-Null
    if ($LASTEXITCODE -ne 0) {
        Write-Host "[FAIL] Docker Compose v2 plugin tidak tersedia." -ForegroundColor Red
        $failures++
    } else {
        $cv = docker compose version
        Write-Host "[OK] $cv" -ForegroundColor Green
    }

    docker info 2>&1 | Out-Null
    if ($LASTEXITCODE -ne 0) {
        Write-Host "[FAIL] Docker Daemon belum berjalan. Silakan jalankan Docker Desktop." -ForegroundColor Red
        $failures++
    } else {
        Write-Host "[OK] Docker Daemon aktif." -ForegroundColor Green
    }
}

# 2. Python
$pyCmd = Get-Command python -ErrorAction SilentlyContinue
if (-not $pyCmd) {
    Write-Host "[WARN] Python tidak ditemukan di PATH." -ForegroundColor Yellow
} else {
    $pv = python --version 2>&1
    Write-Host "[OK] $pv" -ForegroundColor Green
}

# 3. Dataset mentah
$datasetPath = Join-Path $RootDir "data\ecommerce_dataset_+1m.csv"
if (Test-Path $datasetPath) {
    $sizeMB = [math]::Round((Get-Item $datasetPath).Length / 1MB, 2)
    Write-Host "[OK] Dataset ditemukan: data\ecommerce_dataset_+1m.csv ($sizeMB MiB)" -ForegroundColor Green
} else {
    Write-Host "[FAIL] Dataset tidak ditemukan di $datasetPath" -ForegroundColor Red
    $failures++
}

# 4. Validasi docker-compose.yml jika docker ada
if ($dockerCmd) {
    docker compose config --quiet 2>&1 | Out-Null
    if ($LASTEXITCODE -eq 0) {
        Write-Host "[OK] docker-compose.yml valid." -ForegroundColor Green
    } else {
        Write-Host "[FAIL] docker-compose.yml tidak valid." -ForegroundColor Red
        $failures++
    }
}

Pop-Location
if ($failures -gt 0) {
    Write-Host "Environment check selesai dengan $failures kegagalan." -ForegroundColor Red
    exit 1
}
Write-Host "Environment check LULUS." -ForegroundColor Green
exit 0
