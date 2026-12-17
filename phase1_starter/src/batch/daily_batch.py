
import os
from datetime import datetime, timedelta, timezone

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


# 1. PostgreSQL configuration
POSTGRES_URL = "jdbc:postgresql://air-quality-postgres:5432/air_quality"
POSTGRES_USER = "admin"
POSTGRES_PASSWORD = os.environ["POSTGRES_PASSWORD"]


# 2. Initialize Spark
spark = (
    SparkSession.builder
    .appName("AirQualityDailyBatch")
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.sql.shuffle.partitions", "4")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")


# 3. Select the previous day
target_date = os.getenv(
    "BATCH_DATE",
    (datetime.now(timezone.utc) - timedelta(days=1))
    .date().isoformat()
)


# 4. Read measurements from PostgreSQL
measurements = (
    spark.read
    .format("jdbc")
    .option("url", POSTGRES_URL)
    .option("dbtable", "sensor_measurements")
    .option("user", POSTGRES_USER)
    .option("password", POSTGRES_PASSWORD)
    .option("driver", "org.postgresql.Driver")
    .load()
)


# 5. Filter daily measurements
daily_data = (
    measurements
    .withColumn("batch_date", F.to_date("timestamp"))
    .filter(F.col("batch_date") == F.lit(target_date).cast("date"))
)


# 6. Calculate daily metrics
daily_metrics = (
    daily_data
    .groupBy("sensor_id", "batch_date")
    .agg(
        F.avg("pm2_5").alias("avg_pm2_5"),
        F.max("pm2_5").alias("max_pm2_5"),
        F.min("pm2_5").alias("min_pm2_5"),
        F.avg("pm10").alias("avg_pm10"),
        F.max("pm10").alias("max_pm10"),
        F.avg("no2").alias("avg_no2"),
        F.max("no2").alias("max_no2"),
        F.avg("o3").alias("avg_o3"),
        F.max("o3").alias("max_o3"),
        F.avg("temperature").alias("avg_temperature"),
        F.avg("humidity").alias("avg_humidity"),
        F.count("*").alias("total_readings"),
        F.sum(
            F.coalesce(F.col("detected_anomaly"), F.lit(0))
        ).alias("total_anomalies")
    )
)


# 7. Display results
print(f"Daily Batch Processing: {target_date}")

daily_metrics.show(truncate=False)


# 8. Save daily metrics to PostgreSQL
columns = daily_metrics.columns

update_columns = [
    c for c in columns
    if c not in ("sensor_id", "batch_date")
]

placeholders = ", ".join(["?"] * len(columns))

updates = ", ".join(
    f"{c} = EXCLUDED.{c}" for c in update_columns
)

sql = f"""
    INSERT INTO daily_metrics ({", ".join(columns)})
    VALUES ({placeholders})
    ON CONFLICT (sensor_id, batch_date)
    DO UPDATE SET {updates}
"""

jvm = spark._sc._gateway.jvm

connection = jvm.java.sql.DriverManager.getConnection(
    POSTGRES_URL,
    POSTGRES_USER,
    POSTGRES_PASSWORD
)

try:
    connection.setAutoCommit(False)
    statement = connection.prepareStatement(sql)

    try:
        for row in daily_metrics.toLocalIterator():
            for index, value in enumerate(row, start=1):
                if value is None:
                    statement.setObject(index, None)
                elif columns[index - 1] == "batch_date":
                    statement.setDate(
                        index,
                        jvm.java.sql.Date.valueOf(str(value))
                    )
                else:
                    statement.setObject(index, value)

            statement.addBatch()

        statement.executeBatch()
        connection.commit()

        print("Daily metrics saved successfully.")

    finally:
        statement.close()

except Exception:
    connection.rollback()
    raise

finally:
    connection.close()
    spark.stop()


