
$ErrorActionPreference = "Stop"

# ==========================================
# KONFIGURASI
# ==========================================

$Psql = "D:\Development\Databases\PostgreSQL\17\bin\psql.exe"
$HadoopUser = "suryahanjaya"
$HdfsRoot = "/user/$HadoopUser/transjakarta"

# Elasticsearch credentials
$ESUser = Read-Host "Elasticsearch username"
$SecurePass = Read-Host "Elasticsearch password" -AsSecureString
$ESPass = [System.Net.NetworkCredential]::new("", $SecurePass).Password

# ==========================================
# HEADER
# ==========================================

Clear-Host

Write-Host ""
Write-Host "======================================================"
Write-Host "          TRANSJAKARTA STORAGE COMPARISON"
Write-Host "          HDFS | PostgreSQL | Elasticsearch"
Write-Host "======================================================"

# ==========================================
# 1. HDFS
# ==========================================

Write-Host ""
Write-Host "[1] HDFS STORAGE"
Write-Host "------------------------------------------------------"

$HdfsExe = "/home/kipli/bigdata/hadoop-3.4.2/bin/hdfs"

$HdfsPaths = [ordered]@{
    Clean = @{
        CSV = "/user/suryahanjaya/transjakarta/gtfs_clean/csv"
        Parquet = "/user/suryahanjaya/transjakarta/gtfs_clean/parquet"
    }
    "10x" = @{
        CSV = "/user/suryahanjaya/transjakarta/10x/csv"
        Parquet = "/user/suryahanjaya/transjakarta/10x/parquet"
    }
    "100x" = @{
        CSV = "/user/suryahanjaya/transjakarta/100x/csv"
        Parquet = "/user/suryahanjaya/transjakarta/100x/parquet"
    }
}

foreach ($Dataset in $HdfsPaths.Keys) {
    Write-Host ""
    Write-Host "Dataset: $Dataset"

    Write-Host "CSV:"
    wsl.exe $HdfsExe dfs -du -s -h $HdfsPaths[$Dataset].CSV

    if ($LASTEXITCODE -ne 0) {
        throw "Gagal membaca HDFS CSV untuk dataset $Dataset."
    }

    Write-Host "Parquet:"
    wsl.exe $HdfsExe dfs -du -s -h $HdfsPaths[$Dataset].Parquet

    if ($LASTEXITCODE -ne 0) {
        throw "Gagal membaca HDFS Parquet untuk dataset $Dataset."
    }
}
# ==========================================
# 2. POSTGRESQL
# ==========================================

Write-Host ""
Write-Host "[2] POSTGRESQL STORAGE"
Write-Host "------------------------------------------------------"

if (!(Test-Path $Psql)) {
    throw "psql.exe tidak ditemukan: $Psql"
}

$Sql = @"
SELECT
    n.nspname AS schema,
    pg_size_pretty(SUM(pg_total_relation_size(c.oid))) AS storage,
    SUM(pg_total_relation_size(c.oid)) AS bytes
FROM pg_class c
JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE n.nspname IN ('gtfs_clean', 'gtfs_10x', 'gtfs_100x')
AND c.relkind IN ('r', 'm')
GROUP BY n.nspname
ORDER BY CASE n.nspname
    WHEN 'gtfs_clean' THEN 1
    WHEN 'gtfs_10x' THEN 2
    WHEN 'gtfs_100x' THEN 3
END;
"@

& $Psql -h localhost -p 5432 -U postgres -d transjakarta -c $Sql

if ($LASTEXITCODE -ne 0) {
    throw "Query PostgreSQL gagal."
}

# ==========================================
# 3. ELASTICSEARCH
# ==========================================

Write-Host ""
Write-Host "[3] ELASTICSEARCH STORAGE"
Write-Host "------------------------------------------------------"

$ESUser = Read-Host "Elasticsearch username"
$ESPass = Read-Host "Elasticsearch password"

$ESAuth = [Convert]::ToBase64String(
    [Text.Encoding]::UTF8.GetBytes("${ESUser}:${ESPass}")
)

$Response = curl.exe -k -s -f `
    -H "Authorization: Basic $ESAuth" `
    "https://localhost:9200/_cat/indices?format=json&bytes=b&h=index,pri.store.size"

if ($LASTEXITCODE -ne 0) {
    throw "Gagal mengambil data Elasticsearch. Periksa server dan kredensial."
}

$Indices = $Response | ConvertFrom-Json

$Groups = [ordered]@{
    Clean = @()
    "10x" = @()
    "100x" = @()
}

foreach ($Index in $Indices) {
    $Name = $Index.index.ToLower()

    if ($Name -match '100x') {
        $Groups["100x"] += $Index
    }
    elseif ($Name -match '10x') {
        $Groups["10x"] += $Index
    }
    elseif ($Name -match 'clean') {
        $Groups["Clean"] += $Index
    }
}

foreach ($Group in $Groups.Keys) {
    $Total = 0

    foreach ($Index in $Groups[$Group]) {
        $Total += [double]$Index.'pri.store.size'
    }

    $MB = $Total / 1000000

    Write-Host (
        "{0,-8}: {1:N2} MB ({2} indices)" -f `
        $Group, $MB, $Groups[$Group].Count
    )
}

Write-Host ""
Write-Host "======================================================"
Write-Host "STORAGE COMPARISON COMPLETED"
Write-Host "======================================================"