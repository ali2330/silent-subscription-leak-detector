param(
  [Parameter(Mandatory=$true)][string]$InputCsv,
  [string]$HdfsTarget = 'hdfs://namenode:9000/data/silent_leak/raw/subscription_transactions.csv'
)

$ErrorActionPreference = 'Stop'

if (-not (Test-Path $InputCsv)) {
  throw "Input CSV was not found: $InputCsv"
}

Write-Host "Creating HDFS raw directory..."
docker exec namenode hdfs dfs -mkdir -p /data/silent_leak/raw

Write-Host "Copying CSV into HDFS..."
docker cp $InputCsv namenode:/tmp/subscription_transactions.csv
docker exec namenode hdfs dfs -put -f /tmp/subscription_transactions.csv /data/silent_leak/raw/subscription_transactions.csv

docker exec namenode hdfs dfs -ls -h /data/silent_leak/raw
Write-Host "Raw CSV is now available at $HdfsTarget"
