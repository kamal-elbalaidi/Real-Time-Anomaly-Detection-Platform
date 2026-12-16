
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, to_timestamp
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
    .option("startingOffsets", "earliest")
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

# 7. Display structured data
query = (
    df.writeStream
    .format("console")
    .outputMode("append")
    .option("truncate", "false")
    .start()
)

query.awaitTermination()
