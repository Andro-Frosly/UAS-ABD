<#
.SYNOPSIS
    Menjalankan orkestrasi penuh jalur wajib (atau +bonus) dari preflight hingga validasi.
#>
param(
    [switch]$WithBonus
)

$ErrorActionPreference = "Stop"
$ScriptsDir = $PSScriptRoot

& (Join-Path $ScriptsDir "check_environment.ps1")
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }

if ($WithBonus) {
    & (Join-Path $ScriptsDir "start_cluster.ps1") -WithBonus
} else {
    & (Join-Path $ScriptsDir "start_cluster.ps1")
}

& (Join-Path $ScriptsDir "ingest_data.ps1")
& (Join-Path $ScriptsDir "run_mapreduce.ps1")
& (Join-Path $ScriptsDir "run_batch.ps1")
& (Join-Path $ScriptsDir "export_results.ps1")
& (Join-Path $ScriptsDir "validate_pipeline.ps1")

Write-Host "=== SELURUH PIPELINE SELESAI DENGAN SUKSES ===" -ForegroundColor Green
