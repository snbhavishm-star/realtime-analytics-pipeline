"""
spark/jobs/master_stream_job.py
────────────────────────────────────────────────────────────────────────────────
Master Spark Structured Streaming job that:
  1. Reads from 5 Kafka topics simultaneously
  2. Applies schema, parses JSON, enriches data
  3. Runs windowed aggregations
  4. Writes to PostgreSQL, MongoDB, and Azure SQL in parallel
  5. Writes anomaly alerts back to Kafka
────────────────────────────────────────────────────────────────────────────────
"""

import os
import sys
import logging
from datetime import datetime

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.functions import (
    from_json, col, to_timestamp, window, avg, max, min, count,
    sum as _sum, when, lit, current_timestamp, expr
)
from pyspark.sql.types import StringType

# Add project root to path when running via spark-submit
sys.path.insert(0, "/app")

from spark.utils.spark_session import create_spark_session, get_kafka_stream
from spark.utils.schema_definitions import (
    WEATHER_SCHEMA, STOCK_SCHEMA, TRAFFIC_SCHEMA,
    SOCIAL_SCHEMA, IOT_SCHEMA
)
from kafka.config.kafka_config import TOPICS

log = logging.getLogger("MasterStreamJob")
logging.basicConfig(level=logging.INFO)

# ─── Connection Config ────────────────────────────────────────────────────────

PG_URL  = f"jdbc:postgresql://{os.getenv('POSTGRES_HOST','postgresql')}:5432/{os.getenv('POSTGRES_DB','pipeline_db')}"
PG_OPTS = {
    "driver":   "org.postgresql.Driver",
    "user":     os.getenv("POSTGRES_USER", "admin"),
    "password": os.getenv("POSTGRES_PASSWORD", "password"),
}

AZ_URL  = os.getenv("AZURE_SQL_JDBC_URL", "jdbc:sqlserver://yourserver.database.windows.net:1433;database=pipeline_db")
AZ_OPTS = {
    "driver":   "com.microsoft.sqlserver.jdbc.SQLServerDriver",
    "user":     os.getenv("AZURE_SQL_USER", "sqladmin"),
    "password": os.getenv("AZURE_SQL_PASSWORD", "password"),
}

MONGO_DB = "pipeline_db"

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")

# ─── Helper: write batch to JDBC ─────────────────────────────────────────────

def write_jdbc(df: DataFrame, url: str, table: str, opts: dict, mode: str = "append"):
    (df.write
       .format("jdbc")
       .option("url", url)
       .option("dbtable", table)
       .options(**opts)
       .mode(mode)
       .save())

def write_mongo(df: DataFrame, collection: str):
    (df.write
       .format("mongodb")
       .option("database",   MONGO_DB)
       .option("collection", collection)
       .mode("append")
       .save())


# ─── WEATHER STREAM ──────────────────────────────────────────────────────────

def process_weather(spark, raw_stream):
    df = (
        raw_stream
        .filter(col("topic") == TOPICS["weather"])
        .select(from_json(col("value").cast("string"), WEATHER_SCHEMA).alias("d"))
        .select("d.*")
        .withColumn("event_ts", to_timestamp("timestamp"))
        .withColumn("heat_index",
            when(col("temperature") >= 27,
                 col("temperature") * 1.1 + col("humidity") * 0.05
            ).otherwise(col("temperature")))
        .withColumn("comfort_level",
            when((col("temperature").between(18, 26)) & (col("humidity").between(30, 60)), "comfortable")
            .when(col("temperature") > 35, "hot")
            .when(col("temperature") < 5,  "freezing")
            .otherwise("moderate"))
        .withWatermark("event_ts", "5 minutes")
    )

    # 10-minute window aggregations per city
    agg = (
        df.groupBy(window("event_ts", "10 minutes"), "city")
          .agg(
              avg("temperature").alias("avg_temp"),
              max("temperature").alias("max_temp"),
              min("temperature").alias("min_temp"),
              avg("humidity").alias("avg_humidity"),
              avg("wind_speed").alias("avg_wind"),
              count("*").alias("reading_count"),
          )
          .select(
              col("window.start").alias("window_start"),
              col("window.end").alias("window_end"),
              "city", "avg_temp", "max_temp", "min_temp",
              "avg_humidity", "avg_wind", "reading_count"
          )
    )

    # Sink 1: Raw → PostgreSQL
    raw_q = (
        df.writeStream
          .foreachBatch(lambda batch_df, epoch_id:
              write_jdbc(batch_df.drop("event_ts"), PG_URL, "weather_raw", PG_OPTS))
          .option("checkpointLocation", "/tmp/checkpoints/weather_raw")
          .trigger(processingTime="15 seconds")
          .start()
    )

    # Sink 2: Aggregated → MongoDB
    agg_q = (
        agg.writeStream
           .foreachBatch(lambda batch_df, epoch_id:
               write_mongo(batch_df, "weather_aggregated"))
           .option("checkpointLocation", "/tmp/checkpoints/weather_agg")
           .trigger(processingTime="30 seconds")
           .outputMode("update")
           .start()
    )

    # Sink 3: Extreme weather alerts → Azure SQL
    alerts = df.filter(
        (col("temperature") > 40) |
        (col("temperature") < -10) |
        (col("wind_speed") > 25) |
        (col("weather_main").isin("Thunderstorm", "Tornado", "Hurricane"))
    ).withColumn("alert_type", lit("weather_extreme"))

    alert_q = (
        alerts.writeStream
              .foreachBatch(lambda batch_df, epoch_id:
                  write_jdbc(batch_df.drop("event_ts"), AZ_URL, "weather_alerts", AZ_OPTS))
              .option("checkpointLocation", "/tmp/checkpoints/weather_alerts")
              .trigger(processingTime="10 seconds")
              .start()
    )

    return [raw_q, agg_q, alert_q]


# ─── STOCK STREAM ────────────────────────────────────────────────────────────

def process_stocks(spark, raw_stream):
    df = (
        raw_stream
        .filter(col("topic") == TOPICS["stocks"])
        .select(from_json(col("value").cast("string"), STOCK_SCHEMA).alias("d"))
        .select("d.*")
        .withColumn("event_ts", to_timestamp("timestamp"))
        # VWAP approximation
        .withColumn("vwap_approx", (col("high") + col("low") + col("close")) / 3)
        # Bollinger band width (needs historical std - simplified here)
        .withColumn("price_range_pct",
            (col("high") - col("low")) / col("open") * 100)
        .withWatermark("event_ts", "2 minutes")
    )

    # 5-minute OHLCV candles per symbol
    candles = (
        df.groupBy(window("event_ts", "5 minutes"), "symbol", "sector")
          .agg(
              F.first("open").alias("open"),
              max("high").alias("high"),
              min("low").alias("low"),
              F.last("close").alias("close"),
              _sum("volume").alias("volume"),
              avg("change_pct").alias("avg_change_pct"),
              count("*").alias("tick_count"),
          )
          .select(
              col("window.start").alias("candle_start"),
              col("window.end").alias("candle_end"),
              "symbol", "sector", "open", "high", "low",
              "close", "volume", "avg_change_pct", "tick_count"
          )
    )

    # Sink 1: Raw ticks → PostgreSQL
    raw_q = (
        df.writeStream
          .foreachBatch(lambda batch_df, eid:
              write_jdbc(batch_df.drop("event_ts"), PG_URL, "stock_ticks", PG_OPTS))
          .option("checkpointLocation", "/tmp/checkpoints/stocks_raw")
          .trigger(processingTime="5 seconds")
          .start()
    )

    # Sink 2: 5m candles → MongoDB (time-series collection)
    candle_q = (
        candles.writeStream
               .foreachBatch(lambda batch_df, eid:
                   write_mongo(batch_df, "stock_candles_5m"))
               .option("checkpointLocation", "/tmp/checkpoints/stocks_candles")
               .outputMode("update")
               .trigger(processingTime="30 seconds")
               .start()
    )

    # Sink 3: Large movers (>2% in one tick) → Azure SQL for compliance
    movers = df.filter(F.abs(col("change_pct")) > 2.0)
    movers_q = (
        movers.writeStream
              .foreachBatch(lambda batch_df, eid:
                  write_jdbc(batch_df.drop("event_ts"), AZ_URL, "stock_large_movers", AZ_OPTS))
              .option("checkpointLocation", "/tmp/checkpoints/stocks_movers")
              .trigger(processingTime="10 seconds")
              .start()
    )

    return [raw_q, candle_q, movers_q]


# ─── TRAFFIC STREAM ──────────────────────────────────────────────────────────

def process_traffic(spark, raw_stream):
    df = (
        raw_stream
        .filter(col("topic") == TOPICS["traffic"])
        .select(from_json(col("value").cast("string"), TRAFFIC_SCHEMA).alias("d"))
        .select("d.*")
        .withColumn("event_ts", to_timestamp("timestamp"))
        .withColumn("speed_score", (col("speed_kph") / col("free_flow_speed_kph") * 10).cast("int"))
        .withWatermark("event_ts", "5 minutes")
    )

    zone_agg = (
        df.groupBy(window("event_ts", "10 minutes"), "zone")
          .agg(
              avg("jam_factor").alias("avg_jam"),
              avg("speed_kph").alias("avg_speed"),
              avg("delay_secs").alias("avg_delay"),
              count("*").alias("incidents"),
          )
    )

    raw_q = (
        df.writeStream
          .foreachBatch(lambda batch_df, eid:
              write_jdbc(batch_df.drop("event_ts"), PG_URL, "traffic_events", PG_OPTS))
          .option("checkpointLocation", "/tmp/checkpoints/traffic_raw")
          .trigger(processingTime="15 seconds")
          .start()
    )

    agg_q = (
        zone_agg.writeStream
                .foreachBatch(lambda batch_df, eid:
                    write_mongo(batch_df, "traffic_zone_aggregated"))
                .option("checkpointLocation", "/tmp/checkpoints/traffic_agg")
                .outputMode("update")
                .trigger(processingTime="30 seconds")
                .start()
    )

    return [raw_q, agg_q]


# ─── SOCIAL STREAM ───────────────────────────────────────────────────────────

def process_social(spark, raw_stream):
    df = (
        raw_stream
        .filter(col("topic") == TOPICS["social"])
        .select(from_json(col("value").cast("string"), SOCIAL_SCHEMA).alias("d"))
        .select("d.*")
        .withColumn("event_ts", to_timestamp("timestamp"))
        .withColumn("engagement_score",
            (col("likes") + col("reposts") * 3 + col("replies") * 2).cast("double"))
        .withWatermark("event_ts", "10 minutes")
    )

    # Sentiment trend per tracked term (5min windows)
    sentiment_trend = (
        df.groupBy(window("event_ts", "5 minutes"), "tracked_term", "platform")
          .agg(
              avg("sentiment_score").alias("avg_sentiment"),
              count(when(col("sentiment") == "positive", 1)).alias("positive_count"),
              count(when(col("sentiment") == "negative", 1)).alias("negative_count"),
              count(when(col("sentiment") == "neutral",  1)).alias("neutral_count"),
              _sum("reach").alias("total_reach"),
              avg("engagement_score").alias("avg_engagement"),
          )
    )

    raw_q = (
        df.drop("hashtags", "cashtags")   # Arrays → simplified for JDBC
          .writeStream
          .foreachBatch(lambda batch_df, eid:
              write_jdbc(batch_df.drop("event_ts"), PG_URL, "social_posts", PG_OPTS))
          .option("checkpointLocation", "/tmp/checkpoints/social_raw")
          .trigger(processingTime="10 seconds")
          .start()
    )

    # Full document (with arrays) → MongoDB
    full_q = (
        df.writeStream
          .foreachBatch(lambda batch_df, eid:
              write_mongo(batch_df, "social_posts_full"))
          .option("checkpointLocation", "/tmp/checkpoints/social_full")
          .trigger(processingTime="10 seconds")
          .start()
    )

    return [raw_q, full_q]


# ─── IOT STREAM ──────────────────────────────────────────────────────────────

def process_iot(spark, raw_stream):
    df = (
        raw_stream
        .filter(col("topic") == TOPICS["iot"])
        .select(from_json(col("value").cast("string"), IOT_SCHEMA).alias("d"))
        .select("d.*")
        .withColumn("event_ts", to_timestamp("timestamp"))
        .withWatermark("event_ts", "1 minute")
    )

    anomalies = df.filter(col("is_anomaly") == True)

    # 1-min rolling stats per sensor type + location
    sensor_stats = (
        df.groupBy(window("event_ts", "1 minute"), "sensor_type", "location")
          .agg(
              avg("value").alias("avg_value"),
              max("value").alias("max_value"),
              min("value").alias("min_value"),
              count("*").alias("reading_count"),
              count(when(col("is_anomaly"), 1)).alias("anomaly_count"),
          )
    )

    raw_q = (
        df.writeStream
          .foreachBatch(lambda batch_df, eid:
              write_jdbc(batch_df.drop("event_ts"), PG_URL, "iot_readings", PG_OPTS))
          .option("checkpointLocation", "/tmp/checkpoints/iot_raw")
          .trigger(processingTime="5 seconds")
          .start()
    )

    agg_q = (
        sensor_stats.writeStream
                    .foreachBatch(lambda batch_df, eid:
                        write_mongo(batch_df, "iot_sensor_stats"))
                    .option("checkpointLocation", "/tmp/checkpoints/iot_agg")
                    .outputMode("update")
                    .trigger(processingTime="30 seconds")
                    .start()
    )

    alert_q = (
        anomalies.writeStream
                 .foreachBatch(lambda batch_df, eid:
                     write_jdbc(batch_df.drop("event_ts"), AZ_URL, "iot_anomaly_alerts", AZ_OPTS))
                 .option("checkpointLocation", "/tmp/checkpoints/iot_alerts")
                 .trigger(processingTime="5 seconds")
                 .start()
    )

    return [raw_q, agg_q, alert_q]


# ─── ENTRYPOINT ──────────────────────────────────────────────────────────────

def main():
    spark = create_spark_session("RealTimePipeline-Master")
    log.info("SparkSession created ✓")

    all_topics = list(TOPICS.values())
    raw_stream  = get_kafka_stream(spark, all_topics)

    log.info("Starting all stream processors …")
    queries = []
    queries += process_weather(spark, raw_stream)
    queries += process_stocks(spark,  raw_stream)
    queries += process_traffic(spark, raw_stream)
    queries += process_social(spark,  raw_stream)
    queries += process_iot(spark,     raw_stream)

    log.info(f"✅  {len(queries)} streaming queries active. Waiting …")

    # Await termination of any query (they run until killed)
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
