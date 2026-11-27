"""Spark Structured Streaming job: Kafka -> validate -> transform -> PostgreSQL.

Valid events go to traffic_clean; invalid ones go to traffic_rejected with a reason
(a dead-letter table), so bad data is audited instead of silently dropped.
"""
import logging
import os
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import psycopg2
from psycopg2.extras import execute_values
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from config.settings import (KAFKA_BOOTSTRAP_SERVERS, KAFKA_TOPIC, MAX_SPEED_KMH,
                             POSTGRES_DB, POSTGRES_HOST, POSTGRES_PASSWORD,
                             POSTGRES_PORT, POSTGRES_USER, VALID_LOCATIONS, VALID_WEATHER)

logger = logging.getLogger("stream_processor")

CHECKPOINT_DIR = os.getenv("CHECKPOINT_DIR", "/tmp/streamai_checkpoints")
SPARK_KAFKA_PACKAGE = "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1"

# Every field is read as a string first, so wrong types become rejections, not crashes
EVENT_SCHEMA = StructType([
    StructField("time", StringType()),
    StructField("location", StringType()),
    StructField("vehicle_count", StringType()),
    StructField("average_speed", StringType()),
    StructField("weather", StringType()),
    StructField("temperature", StringType()),
])


def build_spark() -> SparkSession:
    return (SparkSession.builder.appName("StreamAI")
            .config("spark.jars.packages", SPARK_KAFKA_PACKAGE)
            .config("spark.sql.shuffle.partitions", "4")
            .getOrCreate())


def parse_and_validate(raw_df):
    """Parse JSON, cast types, add features and a rejection_reason (null = valid)."""
    parsed = raw_df.select(
        F.col("value").cast("string").alias("raw_payload"),
        F.from_json(F.col("value").cast("string"), EVENT_SCHEMA).alias("e"),
    )
    typed = parsed.select(
        "raw_payload",
        F.col("e").isNull().alias("is_malformed"),
        F.to_timestamp("e.time", "yyyy-MM-dd HH:mm:ss").alias("event_time"),
        F.col("e.location").alias("location"),
        F.col("e.vehicle_count").cast("int").alias("vehicle_count"),
        F.col("e.average_speed").cast("double").alias("average_speed"),
        F.col("e.weather").alias("weather"),
        F.col("e.temperature").cast("double").alias("temperature"),
    )
    reason = (
        F.when(F.col("is_malformed"), "malformed_json")
        .when(F.col("event_time").isNull(), "invalid_timestamp")
        .when(~F.col("location").isin(VALID_LOCATIONS), "invalid_location")
        .when(~F.col("weather").isin(VALID_WEATHER), "invalid_weather")
        .when(F.col("vehicle_count").isNull() | (F.col("vehicle_count") < 0), "invalid_vehicle_count")
        .when(F.col("average_speed").isNull() | (F.col("average_speed") < 0)
              | (F.col("average_speed") > MAX_SPEED_KMH), "invalid_speed")
        .when(F.col("temperature").isNull() | ~F.col("temperature").between(-50, 60), "invalid_temperature")
    )
    return (typed.withColumn("rejection_reason", reason)
            .withColumn("time_hour", F.hour("event_time"))
            # Spark: 1 = Sunday ... 7 = Saturday  ->  0 = Monday ... 6 = Sunday
            .withColumn("day_of_week", (F.dayofweek("event_time") + 5) % 7))


def write_batch(batch_df, batch_id: int) -> None:
    """Write one micro-batch to PostgreSQL (idempotent: duplicates are skipped)."""
    batch_df.persist()
    valid_rows = [
        (r.event_time, r.location, r.vehicle_count, r.average_speed, r.weather,
         r.temperature, r.time_hour, r.day_of_week)
        for r in batch_df.filter(F.col("rejection_reason").isNull()).collect()
    ]
    rejected_rows = [
        (r.raw_payload, r.rejection_reason)
        for r in batch_df.filter(F.col("rejection_reason").isNotNull()).collect()
    ]
    batch_df.unpersist()

    if not valid_rows and not rejected_rows:
        return
    conn = psycopg2.connect(host=POSTGRES_HOST, port=POSTGRES_PORT, dbname=POSTGRES_DB,
                            user=POSTGRES_USER, password=POSTGRES_PASSWORD)
    try:
        with conn, conn.cursor() as cur:
            if valid_rows:
                execute_values(cur, """
                    INSERT INTO traffic_clean (event_time, location, vehicle_count, average_speed,
                                               weather, temperature, time_hour, day_of_week)
                    VALUES %s ON CONFLICT (event_time, location) DO NOTHING""", valid_rows)
            if rejected_rows:
                execute_values(cur, """
                    INSERT INTO traffic_rejected (raw_payload, rejection_reason)
                    VALUES %s""", rejected_rows)
        logger.info("Batch %d: %d valid, %d rejected", batch_id, len(valid_rows), len(rejected_rows))
    except psycopg2.Error:
        logger.exception("Batch %d failed to write", batch_id)
        raise  # let Spark retry the batch from its checkpoint
    finally:
        conn.close()


def main() -> None:
    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")

    raw = (spark.readStream.format("kafka")
           .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
           .option("subscribe", KAFKA_TOPIC)
           .option("startingOffsets", "latest")
           .option("failOnDataLoss", "false")
           .load())

    query = (parse_and_validate(raw).writeStream
             .foreachBatch(write_batch)
             .option("checkpointLocation", CHECKPOINT_DIR)
             .trigger(processingTime="5 seconds")
             .start())
    logger.info("Streaming job started")
    query.awaitTermination()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    main()