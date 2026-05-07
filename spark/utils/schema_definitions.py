"""
spark/utils/schema_definitions.py
Avro/JSON schema definitions for all Kafka topics.
"""

from pyspark.sql.types import (
    StructType, StructField,
    StringType, DoubleType, IntegerType, LongType,
    BooleanType, TimestampType, ArrayType
)

WEATHER_SCHEMA = StructType([
    StructField("event_type",   StringType(),  True),
    StructField("timestamp",    StringType(),  True),
    StructField("city",         StringType(),  False),
    StructField("lat",          DoubleType(),  True),
    StructField("lon",          DoubleType(),  True),
    StructField("temperature",  DoubleType(),  True),
    StructField("feels_like",   DoubleType(),  True),
    StructField("temp_min",     DoubleType(),  True),
    StructField("temp_max",     DoubleType(),  True),
    StructField("humidity",     IntegerType(), True),
    StructField("pressure",     IntegerType(), True),
    StructField("wind_speed",   DoubleType(),  True),
    StructField("wind_deg",     IntegerType(), True),
    StructField("visibility",   IntegerType(), True),
    StructField("clouds",       IntegerType(), True),
    StructField("weather_main", StringType(),  True),
    StructField("weather_desc", StringType(),  True),
    StructField("weather_icon", StringType(),  True),
    StructField("rain_1h",      DoubleType(),  True),
    StructField("snow_1h",      DoubleType(),  True),
    StructField("sunrise",      LongType(),    True),
    StructField("sunset",       LongType(),    True),
    StructField("source",       StringType(),  True),
])

STOCK_SCHEMA = StructType([
    StructField("event_type",   StringType(),  True),
    StructField("timestamp",    StringType(),  True),
    StructField("symbol",       StringType(),  False),
    StructField("sector",       StringType(),  True),
    StructField("price",        DoubleType(),  True),
    StructField("open",         DoubleType(),  True),
    StructField("high",         DoubleType(),  True),
    StructField("low",          DoubleType(),  True),
    StructField("close",        DoubleType(),  True),
    StructField("volume",       LongType(),    True),
    StructField("prev_close",   DoubleType(),  True),
    StructField("change",       DoubleType(),  True),
    StructField("change_pct",   DoubleType(),  True),
    StructField("market_cap",   LongType(),    True),
    StructField("sentiment",    StringType(),  True),
    StructField("source",       StringType(),  True),
])

TRAFFIC_SCHEMA = StructType([
    StructField("event_type",           StringType(),  True),
    StructField("timestamp",            StringType(),  True),
    StructField("zone",                 StringType(),  False),
    StructField("incident_id",          StringType(),  True),
    StructField("incident_type",        StringType(),  True),
    StructField("congestion_level",     StringType(),  True),
    StructField("congestion_index",     IntegerType(), True),
    StructField("speed_kph",            DoubleType(),  True),
    StructField("free_flow_speed_kph",  DoubleType(),  True),
    StructField("jam_factor",           DoubleType(),  True),
    StructField("travel_time_secs",     IntegerType(), True),
    StructField("delay_secs",           IntegerType(), True),
    StructField("affected_roads",       IntegerType(), True),
    StructField("lat",                  DoubleType(),  True),
    StructField("lon",                  DoubleType(),  True),
    StructField("is_rush_hour",         BooleanType(), True),
    StructField("source",               StringType(),  True),
])

SOCIAL_SCHEMA = StructType([
    StructField("event_type",      StringType(),  True),
    StructField("timestamp",       StringType(),  True),
    StructField("platform",        StringType(),  True),
    StructField("post_id",         StringType(),  False),
    StructField("tracked_term",    StringType(),  True),
    StructField("text",            StringType(),  True),
    StructField("text_length",     IntegerType(), True),
    StructField("sentiment",       StringType(),  True),
    StructField("sentiment_score", DoubleType(),  True),
    StructField("language",        StringType(),  True),
    StructField("likes",           IntegerType(), True),
    StructField("reposts",         IntegerType(), True),
    StructField("replies",         IntegerType(), True),
    StructField("reach",           LongType(),    True),
    StructField("is_verified",     BooleanType(), True),
    StructField("follower_count",  LongType(),    True),
    StructField("hashtags",        ArrayType(StringType()), True),
    StructField("cashtags",        ArrayType(StringType()), True),
    StructField("source",          StringType(),  True),
])

IOT_SCHEMA = StructType([
    StructField("event_type",    StringType(),  True),
    StructField("timestamp",     StringType(),  True),
    StructField("sensor_id",     StringType(),  False),
    StructField("sensor_type",   StringType(),  True),
    StructField("location",      StringType(),  True),
    StructField("value",         DoubleType(),  True),
    StructField("unit",          StringType(),  True),
    StructField("is_anomaly",    BooleanType(), True),
    StructField("anomaly_score", DoubleType(),  True),
    StructField("battery_pct",   DoubleType(),  True),
    StructField("signal_rssi",   IntegerType(), True),
    StructField("fw_version",    StringType(),  True),
    StructField("source",        StringType(),  True),
])
