"""
spark/utils/spark_session.py
Creates and configures the SparkSession with Kafka + PostgreSQL + MongoDB connectors.
"""

import os
from pyspark.sql import SparkSession


def create_spark_session(app_name: str = "RealTimePipeline") -> SparkSession:
    """
    Build a SparkSession pre-configured with:
    - Kafka structured streaming source
    - PostgreSQL JDBC driver
    - MongoDB Spark connector
    - Azure SQL JDBC driver (same as MSSQL)
    """

    kafka_bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
    mongo_uri       = os.getenv("MONGO_URI", "mongodb://mongodb:27017/pipeline_db")

    spark = (
        SparkSession.builder
        .appName(app_name)
        # ── Kafka ────────────────────────────────────────────────────────────
        .config("spark.jars.packages",
                ",".join([
                    "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0",
                    "org.postgresql:postgresql:42.7.1",
                    "org.mongodb.spark:mongo-spark-connector_2.12:10.3.0",
                    "com.microsoft.sqlserver:mssql-jdbc:12.4.2.jre11",
                ]))
        # ── MongoDB ──────────────────────────────────────────────────────────
        .config("spark.mongodb.read.connection.uri",  mongo_uri)
        .config("spark.mongodb.write.connection.uri", mongo_uri)
        # ── Streaming Checkpointing ──────────────────────────────────────────
        .config("spark.sql.streaming.checkpointLocation", "/tmp/spark-checkpoints")
        # ── Performance ─────────────────────────────────────────────────────
        .config("spark.sql.shuffle.partitions",    "8")
        .config("spark.streaming.backpressure.enabled", "true")
        .config("spark.sql.adaptive.enabled",      "true")
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
        # ── Azure Blob (Delta Lake output) ───────────────────────────────────
        .config("spark.hadoop.fs.azure.account.auth.type",
                os.getenv("AZURE_AUTH_TYPE", "SharedKey"))
        .config(f"spark.hadoop.fs.azure.account.key.{os.getenv('AZURE_STORAGE_ACCOUNT', 'youraccount')}.blob.core.windows.net",
                os.getenv("AZURE_STORAGE_KEY", ""))
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")
    return spark


def get_kafka_stream(spark: SparkSession, topics: list[str], starting_offsets: str = "latest"):
    """Return a raw Kafka streaming DataFrame."""
    return (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"))
        .option("subscribe", ",".join(topics))
        .option("startingOffsets", starting_offsets)
        .option("failOnDataLoss",  "false")
        .option("maxOffsetsPerTrigger", 5000)
        .load()
    )
