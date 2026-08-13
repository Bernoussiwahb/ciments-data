param(
    [int]$Rows = 2000,
    [string]$BatchId = "integration-$((Get-Date).ToUniversalTime().ToString('yyyyMMdd-HHmmss'))"
)

$ErrorActionPreference = 'Stop'
Set-StrictMode -Version Latest
$ProjectRoot = (Resolve-Path (Join-Path $PSScriptRoot '..\..')).Path
Set-Location $ProjectRoot

$LocalRelative = "data\generated\$BatchId"
$ContainerInput = "/opt/project/data/generated/$BatchId"
$Raw = "hdfs://namenode:9000/data/raw/measurements/batch_id=$BatchId"
$Bronze = "hdfs://namenode:9000/data/bronze/measurements/batch_id=$BatchId"
$Silver = "hdfs://namenode:9000/data/silver/measurements/batch_id=$BatchId"
$Quarantine = "hdfs://namenode:9000/data/quarantine/measurements/batch_id=$BatchId"

function Assert-LastExitCode([string]$Step) {
    if ($LASTEXITCODE -ne 0) {
        throw "$Step failed with exit code $LASTEXITCODE."
    }
}

function Invoke-Spark([string]$Command, [string]$Step) {
    docker compose --profile tools run --rm spark-submit $Command
    Assert-LastExitCode $Step
}

Write-Host "[1/10] Synthetic generation: $Rows rows - $BatchId"
& .\.venv\Scripts\python.exe simulation\generate_large_dataset.py --rows $Rows --equipment-count 18 --site-count 2 --start-date 2026-01-01T00:00:00Z --end-date 2026-01-02T23:59:00Z --frequency 1min --batch-size 500 --output-format csv --output-dir $LocalRelative --files 4 --seed 2026 --invalid-rate 0.02
Assert-LastExitCode 'Generation'

Write-Host '[2/10] Generator validation'
& .\.venv\Scripts\python.exe simulation\validate_generated_data.py --input-dir $LocalRelative --frequency-seconds 60 --batch-size 500 --report "manifests\validation\$BatchId-generator.json"
Assert-LastExitCode 'Generator validation'

Write-Host '[3/10] HDFS Raw ingestion'
Invoke-Spark "/opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/project/src/ingestion/ingest_batch_to_hdfs.py --input-dir $ContainerInput --pattern measurements_part_*.csv --hdfs-output hdfs://namenode:9000/data/raw/measurements --batch-id $BatchId" 'Ingestion HDFS'

Write-Host '[4/10] Bronze build'
Invoke-Spark "/opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/project/src/bronze/build_bronze_spark.py --input $Raw --output hdfs://namenode:9000/data/bronze/measurements --source-format csv --batch-id $BatchId" 'Bronze'

Write-Host '[5/10] Bronze validation'
Invoke-Spark "/opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/project/src/bronze/validate_bronze_spark.py --raw-input $Raw --bronze-input $Bronze --source-format csv --report /opt/project/manifests/validation/$BatchId-bronze.json" 'Validation Bronze'

Write-Host '[6/10] Silver and Quarantine build'
Invoke-Spark "/opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/project/src/silver/build_silver_spark.py --input $Bronze --silver-output hdfs://namenode:9000/data/silver/measurements --quarantine-output hdfs://namenode:9000/data/quarantine/measurements --batch-id $BatchId --frequency-seconds 60" 'Silver'

Write-Host '[7/10] Silver validation'
Invoke-Spark "/opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/project/src/silver/validate_silver_spark.py --bronze-input $Bronze --silver-input $Silver --quarantine-input $Quarantine --frequency-seconds 60 --report /opt/project/manifests/validation/$BatchId-silver.json" 'Validation Silver'

Write-Host '[8/10] Gold build'
Invoke-Spark "/opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/project/src/gold/build_gold_spark.py --silver-input $Silver --quarantine-input $Quarantine --output hdfs://namenode:9000/data/gold --batch-id $BatchId --frequency-seconds 60" 'Gold'

Write-Host '[9/10] Gold validation'
Invoke-Spark "/opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/project/src/gold/validate_gold_spark.py --silver-input $Silver --quarantine-input $Quarantine --gold-root hdfs://namenode:9000/data/gold --batch-id $BatchId --report /opt/project/manifests/validation/$BatchId-gold.json" 'Validation Gold'

Write-Host '[10/10] Spark SQL'
Invoke-Spark "/opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/project/src/gold/run_spark_sql.py --bootstrap-file /opt/project/sql/create_tables.sql --file /opt/project/sql/quality_queries.sql --show-rows 5" 'Spark SQL'

Write-Host "INTEGRATION_SUCCESS batch_id=$BatchId rows=$Rows"
