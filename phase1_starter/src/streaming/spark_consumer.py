import os
from pyspark.sql import SparkSession

from pyspark.sql.functions import (
    col, from_json, to_timestamp, when,
    window, avg, max, min, count, sum, round,
    isnan
)

from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    DoubleType,
    IntegerType
)

# 1. Kafka configuration
KAFKA_SERVER = "kafka:19092"
KAFKA_TOPIC = "raw_data"


# PostgreSQL configuration
POSTGRES_URL = "jdbc:postgresql://air-quality-postgres:5432/air_quality"
POSTGRES_USER = "admin"
POSTGRES_PASSWORD = os.environ["POSTGRES_PASSWORD"]




# 2. Initialize Spark
spark = (
    SparkSession.builder
    .appName("AirQualityStreaming")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")
spark.conf.set("spark.sql.session.timeZone", "UTC")

# 3. Define JSON schema
schema = StructType([
    StructField("sensor_id", StringType()),
    StructField("timestamp", StringType()),

    StructField("location", StructType([
        StructField("lat", DoubleType()),
        StructField("lon", DoubleType())
    ])),

    StructField("measurements", StructType([
        StructField("pm2_5", DoubleType()),
        StructField("pm10", DoubleType()),
        StructField("no2", DoubleType()),
        StructField("o3", DoubleType()),
        StructField("temperature", DoubleType()),
        StructField("humidity", DoubleType())
    ])),

    StructField("status", StringType()),
    StructField("is_anomaly", IntegerType()),
    StructField("anomaly_type", StringType())
])

# 4. Read Kafka stream
raw_df = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", KAFKA_SERVER)
    .option("subscribe", KAFKA_TOPIC)
    .option("startingOffsets", "latest")
    .load()
)

# 5. Parse JSON
parsed_df = raw_df.select(
    from_json(
        col("value").cast("string"),
        schema
    ).alias("data")
)

# 6. Flatten JSON into columns
df = parsed_df.select(
    col("data.sensor_id").alias("sensor_id"),
    to_timestamp(col("data.timestamp")).alias("timestamp"),
    col("data.location.lat").alias("latitude"),
    col("data.location.lon").alias("longitude"),
    col("data.measurements.pm2_5").alias("pm2_5"),
    col("data.measurements.pm10").alias("pm10"),
    col("data.measurements.no2").alias("no2"),
    col("data.measurements.o3").alias("o3"),
    col("data.measurements.temperature").alias("temperature"),
    col("data.measurements.humidity").alias("humidity"),
    col("data.status").alias("status"),
    col("data.is_anomaly").alias("is_anomaly"),
    col("data.anomaly_type").alias("anomaly_type")
)


# 7. Data Cleaning and Validation
df_clean = df.filter(
    col("sensor_id").isNotNull() &
    (col("sensor_id") != "") &
    col("timestamp").isNotNull() &
    col("latitude").between(-90, 90) &
    col("longitude").between(-180, 180) &
    (col("pm2_5") >= 0) &
    (col("pm10") >= 0) &
    (col("no2") >= 0) &
    (col("o3") >= 0) &
    (~isnan("pm2_5")) &
    (~isnan("pm10")) &
    (~isnan("no2")) &
    (~isnan("o3")) &
    col("temperature").between(-50, 60) &
    col("humidity").between(0, 100)
)

# 8. Duplicate Detection
df_unique = (
    df_clean
    .withWatermark("timestamp", "2 minutes")
    .dropDuplicates(["sensor_id", "timestamp"])
)

# 9. Anomaly Detection
df_result = df_unique.withColumn(
    "detected_anomaly",
    when(
        (col("pm2_5") > 100) |
        (col("pm10") > 150) |
        (col("no2") > 100) |
        (col("o3") > 120),
        1
    ).otherwise(0)
)

# 10. Window Aggregation
df_aggregated = (
    df_result
    .groupBy(
        window(col("timestamp"), "1 minute"),
        col("sensor_id")
    )
    .agg(
        round(avg("pm2_5"), 2).alias("avg_pm2_5"),
        max("pm2_5").alias("max_pm2_5"),
        min("pm2_5").alias("min_pm2_5"),
        round(avg("pm10"), 2).alias("avg_pm10"),
        max("pm10").alias("max_pm10"),
        round(avg("no2"), 2).alias("avg_no2"),
        max("no2").alias("max_no2"),
        round(avg("o3"), 2).alias("avg_o3"),
        max("o3").alias("max_o3"),
        round(avg("temperature"), 2).alias("avg_temperature"),
        round(avg("humidity"), 2).alias("avg_humidity"),
        count("*").alias("total_readings"),
        sum("detected_anomaly").alias("total_anomalies")
    )
    .select(
        "sensor_id",
        col("window.start").alias("window_start"),
        col("window.end").alias("window_end"),
        "avg_pm2_5",
        "max_pm2_5",
        "min_pm2_5",
        "avg_pm10",
        "max_pm10",
        "avg_no2",
        "max_no2",
        "avg_o3",
        "max_o3",
        "avg_temperature",
        "avg_humidity",
        "total_readings",
        "total_anomalies"
    )
)


# 11. Write data to PostgreSQL

def write_to_postgres(batch_df, table_name):

    primary_keys = {
        "sensor_measurements": ["sensor_id", "timestamp"],
        "anomalies": ["sensor_id", "timestamp"],
        "aggregated_metrics": [
            "sensor_id", "window_start", "window_end"
        ]
    }

    keys = primary_keys[table_name]
    columns = batch_df.columns

    column_names = ", ".join(f'"{c}"' for c in columns)
    placeholders = ", ".join(["?"] * len(columns))
    conflict_keys = ", ".join(f'"{c}"' for c in keys)

    sql = (
        f"INSERT INTO {table_name} ({column_names}) "
        f"VALUES ({placeholders}) "
        f"ON CONFLICT ({conflict_keys}) DO NOTHING"
    )

    jvm = spark._jvm

    properties = jvm.java.util.Properties()
    properties.setProperty("user", POSTGRES_USER)
    properties.setProperty("password", POSTGRES_PASSWORD)

    driver = jvm.org.postgresql.Driver()
    connection = driver.connect(POSTGRES_URL, properties)

    try:
        connection.setAutoCommit(False)
        statement = connection.prepareStatement(sql)

        try:
            for row in batch_df.toLocalIterator():
                for i, column in enumerate(columns, 1):
                    value = row[column]

                    if value is None:
                        statement.setNull(i, jvm.java.sql.Types.NULL)

                    elif column in (
                        "timestamp", "window_start", "window_end"
                    ):
                        statement.setObject(
                            i,
                            value.isoformat() + "+00:00",
                            jvm.java.sql.Types.OTHER
                        )

                    else:
                        statement.setObject(i, value)

                statement.addBatch()

            statement.executeBatch()
            connection.commit()

        finally:
            statement.close()

    except Exception:
        connection.rollback()
        raise

    finally:
        connection.close()



# 12. Save all measurements and anomalies

def save_measurements_and_anomalies(batch_df, batch_id):

    if batch_df.isEmpty():
        return

    # Save all cleaned measurements with anomaly detection results
    write_to_postgres(
        batch_df,
        "sensor_measurements"
    )

    # Select only detected anomalies
    anomalies_df = (
        batch_df
        .filter(col("detected_anomaly") == 1)
        .select(
            "sensor_id",
            "timestamp",
            "pm2_5",
            "pm10",
            "no2",
            "o3",
            "detected_anomaly"
        )
    )

    if not anomalies_df.isEmpty():
        write_to_postgres(
            anomalies_df,
            "anomalies"
        )


# 13. Save aggregated metrics

def save_aggregations(batch_df, batch_id):

    if not batch_df.isEmpty():
        write_to_postgres(
            batch_df,
            "aggregated_metrics"
        )


# 14. Start measurements streaming

measurements_query = (
    df_result.writeStream
    .foreachBatch(save_measurements_and_anomalies)
    .outputMode("append")
    .option("checkpointLocation", "/app/checkpoints/measurements")
    .trigger(processingTime="10 seconds")
    .start()
)


# 15. Start aggregated metrics streaming

aggregated_query = (
    df_aggregated.writeStream
    .foreachBatch(save_aggregations)
    .outputMode("append")
    .option("checkpointLocation", "/app/checkpoints/aggregations")
    .trigger(processingTime="10 seconds")
    .start()
)

# 16. Wait for streaming termination

spark.streams.awaitAnyTermination()

