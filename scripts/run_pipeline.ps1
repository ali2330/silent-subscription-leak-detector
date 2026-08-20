param(
  [Parameter(Mandatory=$true)][string]$InputCsv,
  [switch]$UseLocalFallback
)

$ErrorActionPreference = 'Stop'
$Project = Split-Path -Parent $PSScriptRoot

if (-not (Test-Path $InputCsv)) {
  throw "Input CSV was not found: $InputCsv"
}

if ($UseLocalFallback) {
  Write-Host '[1/1] Running local fallback and creating dashboard files...'
  python "$Project\scripts\local_prototype.py" --input "$InputCsv" --outdir "$Project\dashboard\output"
  Write-Host 'Dashboard files are available in dashboard\output.'
  exit 0
}

Write-Host '[1/5] Starting Kafka, HDFS, Spark, and Hive services...'
docker compose -f "$Project\docker-compose.yml" up -d

Write-Host '[2/5] Uploading CSV to HDFS...'
& "$Project\scripts\upload_to_hdfs.ps1" -InputCsv $InputCsv

Write-Host '[3/5] Running Spark/PySpark architecture pipeline...'
docker exec spark spark-submit --master local[*] /opt/project/src/pipeline.py `
  --input hdfs://namenode:9000/data/silent_leak/raw/subscription_transactions.csv `
  --input-format csv `
  --output hdfs://namenode:9000/data/silent_leak/curated

Write-Host '[4/5] Creating Hive tables and analytical views...'
docker cp "$Project\hive\curated_tables.sql" hive-metastore:/tmp/curated_tables.sql
# Run this command from a Hive client container or a local Hive installation.
Write-Host 'Run: hive -f hive\curated_tables.sql'

Write-Host '[5/5] Downloading curated datasets from HDFS and exporting for Power BI...'
& "$Project\scripts\download_curated_from_hdfs.ps1" -HdfsRoot '/data/silent_leak/curated' -LocalRoot "$Project\data\curated"
python "$Project\scripts\export_powerbi.py" --input "$Project\data\curated" --outdir "$Project\dashboard\output"

Write-Host 'Pipeline completed. Import dashboard\output\*.csv into Power BI.'
