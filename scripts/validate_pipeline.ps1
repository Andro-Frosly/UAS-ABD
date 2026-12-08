<#
.SYNOPSIS
    6. Menjalankan seluruh unit test dan validasi rekonsiliasi data secara lokal.
#>
$ErrorActionPreference = "Stop"
Set-Location (Split-Path -Parent $PSScriptRoot)

Write-Host "=== Menjalankan Unit Tests & Validasi Pipeline ===" -ForegroundColor Cyan
python -m unittest discover -s tests -v
if ($LASTEXITCODE -ne 0) { exit 1 }

Write-Host "[OK] Seluruh test validasi lulus." -ForegroundColor Green
