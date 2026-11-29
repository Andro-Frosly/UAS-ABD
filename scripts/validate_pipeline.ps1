<#
.SYNOPSIS
    Menjalankan seluruh unit test dan validasi rekonsiliasi data secara lokal.
#>
$ErrorActionPreference = "Stop"
$RootDir = Split-Path -Parent $PSScriptRoot
Push-Location $RootDir

try {
    Write-Host "=== Menjalankan Unit Tests & Validasi Pipeline ===" -ForegroundColor Cyan
    python -m unittest discover -s tests -v
    if ($LASTEXITCODE -ne 0) { throw "Sebagian test gagal!" }
    Write-Host "[OK] Seluruh test validasi lulus." -ForegroundColor Green
}
finally {
    Pop-Location
}
