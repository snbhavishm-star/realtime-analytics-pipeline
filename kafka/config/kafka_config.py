"""
kafka/config/kafka_config.py
Centralized Kafka configuration and topic definitions.
"""

import os
from dataclasses import dataclass, field
from typing import List

# ─── Topic Definitions ────────────────────────────────────────────────────────

TOPICS = {
    "weather":      "realtime.weather.raw",
    "stocks":       "realtime.stocks.raw",
    "traffic":      "realtime.traffic.raw",
    "social":       "realtime.social.raw",
    "iot":          "realtime.iot.raw",
    # Processed (written back by Spark for downstream consumers)
    "weather_proc": "realtime.weather.processed",
    "stocks_proc":  "realtime.stocks.processed",
    "alerts":       "realtime.alerts",
}

TOPIC_CONFIGS = {
    TOPICS["weather"]:      {"num_partitions": 3,  "replication_factor": 1},
    TOPICS["stocks"]:       {"num_partitions": 6,  "replication_factor": 1},
    TOPICS["traffic"]:      {"num_partitions": 4,  "replication_factor": 1},
    TOPICS["social"]:       {"num_partitions": 8,  "replication_factor": 1},
    TOPICS["iot"]:          {"num_partitions": 12, "replication_factor": 1},
    TOPICS["alerts"]:       {"num_partitions": 2,  "replication_factor": 1},
}

# ─── Producer Config ──────────────────────────────────────────────────────────

def get_producer_config(client_id: str = "pipeline-producer") -> dict:
    return {
        "bootstrap.servers":            os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
        "client.id":                    client_id,
        "acks":                         "all",           # Wait for all replicas
        "retries":                      5,
        "retry.backoff.ms":             500,
        "linger.ms":                    10,              # Batch for 10ms
        "batch.size":                   16384,
        "compression.type":             "snappy",
        "enable.idempotence":           True,
        "max.in.flight.requests.per.connection": 5,
    }

# ─── Consumer Config ──────────────────────────────────────────────────────────

def get_consumer_config(group_id: str, client_id: str = "pipeline-consumer") -> dict:
    return {
        "bootstrap.servers":  os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
        "group.id":           group_id,
        "client.id":          client_id,
        "auto.offset.reset":  "latest",
        "enable.auto.commit": False,           # Manual commit for exactly-once
        "max.poll.records":   500,
        "session.timeout.ms": 30000,
        "heartbeat.interval.ms": 10000,
    }

# ─── Schema Registry ─────────────────────────────────────────────────────────

SCHEMA_REGISTRY_URL = os.getenv("SCHEMA_REGISTRY_URL", "http://localhost:8081")
