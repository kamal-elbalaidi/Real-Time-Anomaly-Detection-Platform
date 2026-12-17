
$ErrorActionPreference = "Stop"

docker exec air-quality-spark /opt/spark/bin/spark-submit --master "local[2]" --conf spark.jars.ivy=/tmp/.ivy2 --packages org.postgresql:postgresql:42.7.5 /app/src/batch/daily_batch.py

if ($LASTEXITCODE -ne 0) {
    throw "Daily Batch failed."
}

Write-Host "Daily Batch completed successfully."
