param(
  [string]$HdfsRoot = '/data/silent_leak/curated',
  [string]$LocalRoot = "$PSScriptRoot\..\data\curated"
)

$ErrorActionPreference = 'Stop'
New-Item -ItemType Directory -Force -Path $LocalRoot | Out-Null

docker exec namenode hdfs dfs -get -f "$HdfsRoot/curated_customers" /tmp/curated_customers

docker exec namenode hdfs dfs -get -f "$HdfsRoot/curated_subscriptions" /tmp/curated_subscriptions
docker exec namenode hdfs dfs -get -f "$HdfsRoot/curated_merchants" /tmp/curated_merchants

docker cp namenode:/tmp/curated_customers "$LocalRoot\curated_customers"
docker cp namenode:/tmp/curated_subscriptions "$LocalRoot\curated_subscriptions"
docker cp namenode:/tmp/curated_merchants "$LocalRoot\curated_merchants"

Write-Host "Curated datasets downloaded to $LocalRoot"
