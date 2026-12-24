<#
.SYNOPSIS
    Proje testlerini, arsiv dogrulamasini, istatistik analizini ve Docker Compose
    sozdizimini tek komutla calistirir.

.EXAMPLE
    .\scripts\check.ps1
    .\scripts\check.ps1 -SkipDocker
    .\scripts\check.ps1 -SkipStats
#>
param(
    [switch]$SkipDocker,
    [switch]$SkipStats
)

$ErrorActionPreference = "Stop"
$RepoRoot = Resolve-Path (Join-Path $PSScriptRoot "..")
Push-Location $RepoRoot

$Failures = @()

function Run-Check {
    param(
        [string]$Name,
        [scriptblock]$Action
    )
    Write-Host ""
    Write-Host "==> $Name" -ForegroundColor Cyan
    try {
        & $Action
        if ($LASTEXITCODE -ne 0) {
            throw "Cikis kodu: $LASTEXITCODE"
        }
        Write-Host "[OK] $Name" -ForegroundColor Green
    } catch {
        Write-Host "[HATA] $Name -> $_" -ForegroundColor Red
        $script:Failures += $Name
    }
}

try {
    Run-Check "Birim ve yapi testleri (unittest)" {
        python -m unittest discover -s tests -v
    }

    Run-Check "Arsiv deney verisi dogrulamasi (verify_results.py)" {
        python verify_results.py
    }

    if (-not $SkipStats) {
        Run-Check "Istatistiksel analiz (analyze_stats.py)" {
            python analyze_stats.py
        }
    }

    if (-not $SkipDocker) {
        Run-Check "Docker Compose sozdizimi (docker compose config)" {
            docker compose config --quiet
        }
    }

    Write-Host ""
    if ($Failures.Count -eq 0) {
        Write-Host "Tum kontroller basariyla tamamlandi." -ForegroundColor Green
        exit 0
    } else {
        Write-Host ("Basarisiz kontroller: " + ($Failures -join ", ")) -ForegroundColor Red
        exit 1
    }
} finally {
    Pop-Location
}
