param(
    [string]$CsvPath = "fpm-deployment/data/ai4i2020.csv",
    [double]$Rate = 1.0,
    [string]$Broker = "127.0.0.1:9092",
    [string]$Topic = "ai4i-sensor-stream"
)

$ErrorActionPreference = "Stop"
$ComposeFile = "fpm-deployment/docker-compose.yml"

Write-Host "=== [1/6] Checking Docker Desktop Engine ===" -ForegroundColor Cyan
$dockerReady = $false
try {
    docker info > $null 2>&1
    if ($LASTEXITCODE -eq 0) { $dockerReady = $true }
} catch {}

if (-not $dockerReady) {
    $dockerExe = "C:\Program Files\Docker\Docker\Docker Desktop.exe"
    if (Test-Path $dockerExe) {
        Write-Host "Starting Docker Desktop in background..." -ForegroundColor Yellow
        Start-Process $dockerExe
    } else {
        Write-Error "Docker Desktop not found at $dockerExe. Please launch Docker Desktop manually."
    }
    while (-not $dockerReady) {
        Start-Sleep -Seconds 5
        try {
            docker info > $null 2>&1
            if ($LASTEXITCODE -eq 0) { $dockerReady = $true }
        } catch {}
        Write-Host "Waiting for Docker Engine..." -ForegroundColor DarkGray
    }
}
Write-Host "Docker Engine is ready." -ForegroundColor Green

Write-Host "`n=== [2/6] Verifying Model & Dataset Artifacts ===" -ForegroundColor Cyan
$requiredFiles = @(
    $ComposeFile,
    $CsvPath,
    "fpm-deployment/model/xgb_model.json",
    "fpm-deployment/model/bundle_meta.json",
    "fpm-deployment/producer/1_kafka_producer.py",
    "fpm-deployment/spark/2_pyspark_processor.py",
    "fpm-deployment/cassandra/schema.cql"
)
foreach ($f in $requiredFiles) {
    if (-not (Test-Path $f)) {
        Write-Error "Missing required deployment file: $f"
    }
}
Write-Host "All model, schema, and script artifacts verified." -ForegroundColor Green

Write-Host "`n=== [3/6] Starting Core Infrastructure (Zookeeper, Kafka, Cassandra) ===" -ForegroundColor Cyan
docker compose -f $ComposeFile up -d zookeeper kafka cassandra
if ($LASTEXITCODE -ne 0) {
    Write-Error "Docker Compose failed to start core services. Run 'docker logs fpm-zookeeper' or 'docker logs fpm-kafka' to inspect."
}

Write-Host "Waiting for Kafka & Cassandra to become healthy..." -ForegroundColor Yellow
$infraHealthy = $false
for ($i = 1; $i -le 35; $i++) {
    $kafkaHealth = docker inspect --format="{{.State.Health.Status}}" fpm-kafka 2>$null
    $cassHealth  = docker inspect --format="{{.State.Health.Status}}" fpm-cassandra 2>$null
    if ($kafkaHealth -eq "healthy" -and $cassHealth -eq "healthy") {
        $infraHealthy = $true
        break
    }
    Write-Host "  [Check $i/35] Kafka: $kafkaHealth | Cassandra: $cassHealth" -ForegroundColor DarkGray
    Start-Sleep -Seconds 3
}
if (-not $infraHealthy) {
    Write-Error "Kafka or Cassandra did not become healthy in time. Check 'docker ps -a'."
}
Write-Host "Kafka (9092) and Cassandra (9042) are healthy!" -ForegroundColor Green

Write-Host "`n=== [4/6] Applying Cassandra Keyspace & Table Schema ===" -ForegroundColor Cyan
docker exec fpm-cassandra cqlsh -f /schema.cql
if ($LASTEXITCODE -ne 0) {
    Write-Error "Failed to execute /schema.cql inside fpm-cassandra."
}
Write-Host "Schema verified (fpm_keyspace.forecast_telemetry)." -ForegroundColor Green

Write-Host "`n=== [5/6] Starting PySpark Streaming & Grafana ===" -ForegroundColor Cyan
docker compose -f $ComposeFile up -d spark-streaming grafana
if ($LASTEXITCODE -ne 0) {
    Write-Error "Failed to start spark-streaming or grafana."
}

$pluginCheck = docker exec fpm-grafana grafana cli plugins ls 2>$null | Select-String "hadesarchitect-cassandra-datasource"
if (-not $pluginCheck) {
    Write-Host "Installing Grafana Cassandra datasource plugin..." -ForegroundColor Yellow
    docker exec fpm-grafana grafana cli plugins install hadesarchitect-cassandra-datasource
    docker restart fpm-grafana | Out-Null
}

Write-Host "Waiting 12 seconds for Spark streaming context to attach to Kafka..." -ForegroundColor Yellow
Start-Sleep -Seconds 12
$sparkStatus = docker inspect --format="{{.State.Running}}" fpm-spark 2>$null
if ($sparkStatus -ne "true") {
    Write-Warning "fpm-spark was not running; restarting once..."
    docker restart fpm-spark | Out-Null
    Start-Sleep -Seconds 10
}

Write-Host "`n=== [6/6] Pipeline Online! Launching Infinite Kafka Producer ===" -ForegroundColor Green
Write-Host "Grafana Dashboard: http://127.0.0.1:3000 (admin / admin)" -ForegroundColor Cyan
Write-Host "Streaming dataset: $CsvPath (Rate: ${Rate}s) -> Press Ctrl+C to stop producer`n" -ForegroundColor Cyan

python fpm-deployment/producer/1_kafka_producer.py --csv $CsvPath --broker $Broker --topic $Topic --rate $Rate