
$ErrorActionPreference = "Stop"

# Project root
$ProjectRoot = Split-Path -Parent $PSScriptRoot

# PostgreSQL configuration
$PsqlPath = "D:\Development\Databases\PostgreSQL\17\bin\psql.exe"
$Database = "transjakarta"
$User = "postgres"

# Input SQL
$SqlFile = Join-Path $ProjectRoot "Database\PostgreSQL\benchmark_queries.sql"

# Fixed output location
$OutputFolder = Join-Path $ProjectRoot "Benchmark\PostgreSQL"
$OutputFile = Join-Path $OutputFolder "postgresql_benchmark_raw.txt"

# Create output folder
New-Item -ItemType Directory -Force -Path $OutputFolder | Out-Null

# Validate paths
if (!(Test-Path $PsqlPath)) {
    throw "PostgreSQL executable not found."
}

if (!(Test-Path $SqlFile)) {
    throw "Benchmark SQL file not found."
}

Write-Host "========================================"
Write-Host "POSTGRESQL BENCHMARK"
Write-Host "========================================"
Write-Host "Output: $OutputFile"
Write-Host "Started: $(Get-Date)"
Write-Host "========================================"

# Run benchmark and overwrite previous result
& $PsqlPath `
    -U $User `
    -d $Database `
    -P pager=off `
    -v ON_ERROR_STOP=1 `
    -f $SqlFile 2>&1 |
    Tee-Object -FilePath $OutputFile

$ExitCode = $LASTEXITCODE

Write-Host ""
if ($ExitCode -eq 0) {
    Write-Host "BENCHMARK COMPLETED"
    Write-Host "Result: $OutputFile"
} else {
    Write-Host "BENCHMARK FAILED. Exit code: $ExitCode"
}

exit $ExitCode
