"""
scripts/pipeline_monitor.py
─────────────────────────────────────────────────────────────────────────────
Polls all pipeline components every 30s and prints a live health table.
Run with: python scripts/pipeline_monitor.py
─────────────────────────────────────────────────────────────────────────────
"""

import os
import time
import json
import logging
from datetime import datetime, timezone

import psycopg2
from confluent_kafka import Consumer, KafkaException
from confluent_kafka.admin import AdminClient

logging.basicConfig(level=logging.WARNING)

PG_DSN = (
    f"host={os.getenv('POSTGRES_HOST','localhost')} "
    f"port=5432 "
    f"dbname={os.getenv('POSTGRES_DB','pipeline_db')} "
    f"user={os.getenv('POSTGRES_USER','admin')} "
    f"password={os.getenv('POSTGRES_PASSWORD','pipeline_secret')}"
)

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")

TABLES = {
    "weather":  "weather_raw",
    "stocks":   "stock_ticks",
    "traffic":  "traffic_events",
    "social":   "social_posts",
    "iot":      "iot_readings",
}


def check_postgres() -> dict:
    results = {}
    try:
        conn = psycopg2.connect(PG_DSN)
        cur  = conn.cursor()
        for name, table in TABLES.items():
            cur.execute(
                f"SELECT COUNT(*) FROM {table} WHERE ingested_at > NOW() - INTERVAL '1 minute'"
            )
            results[name] = cur.fetchone()[0]
        conn.close()
    except Exception as e:
        results["error"] = str(e)
    return results


def check_kafka_lag() -> dict:
    """Returns consumer group lag per topic (simplified)."""
    try:
        admin = AdminClient({"bootstrap.servers": KAFKA_BOOTSTRAP})
        meta  = admin.list_topics(timeout=5)
        return {t: len(meta.topics[t].partitions) for t in meta.topics if not t.startswith("_")}
    except Exception:
        return {}


def print_health():
    now = datetime.now(timezone.utc).strftime("%H:%M:%S UTC")
    print(f"\n{'═'*60}")
    print(f"  Pipeline Health Monitor — {now}")
    print(f"{'═'*60}")

    # PostgreSQL record counts (last 1 min)
    pg = check_postgres()
    print(f"\n  {'Source':<12} {'Records/min':>12}  {'Status':<10}")
    print(f"  {'──────':<12} {'───────────':>12}  {'──────':<10}")
    for src, cnt in pg.items():
        if src == "error":
            print(f"  {'PostgreSQL':<12} {'ERROR':>12}  ❌ {cnt}")
            continue
        status = "✅ OK" if cnt > 0 else "⚠️  IDLE"
        print(f"  {src:<12} {cnt:>12}  {status}")

    # Kafka topics
    topics = check_kafka_lag()
    if topics:
        print(f"\n  {'Kafka Topic':<30} {'Partitions':>10}")
        print(f"  {'───────────':<30} {'──────────':>10}")
        for topic, parts in sorted(topics.items()):
            print(f"  {topic:<30} {parts:>10}")

    print(f"\n{'─'*60}")


if __name__ == "__main__":
    print("Starting Pipeline Monitor (Ctrl+C to stop)…")
    while True:
        print_health()
        time.sleep(30)
