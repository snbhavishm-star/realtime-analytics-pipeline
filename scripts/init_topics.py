"""
scripts/init_topics.py
Creates all Kafka topics with correct partition counts.
Run once before starting producers: python scripts/init_topics.py
"""

import os
import logging
from confluent_kafka.admin import AdminClient, NewTopic

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
log = logging.getLogger("TopicInit")

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")

TOPICS_TO_CREATE = [
    NewTopic("realtime.weather.raw",    num_partitions=3,  replication_factor=1),
    NewTopic("realtime.stocks.raw",     num_partitions=6,  replication_factor=1),
    NewTopic("realtime.traffic.raw",    num_partitions=4,  replication_factor=1),
    NewTopic("realtime.social.raw",     num_partitions=8,  replication_factor=1),
    NewTopic("realtime.iot.raw",        num_partitions=12, replication_factor=1),
    NewTopic("realtime.weather.processed", num_partitions=3, replication_factor=1),
    NewTopic("realtime.stocks.processed",  num_partitions=6, replication_factor=1),
    NewTopic("realtime.alerts",         num_partitions=2,  replication_factor=1),
]


def main():
    admin = AdminClient({"bootstrap.servers": BOOTSTRAP})
    log.info(f"Connected to Kafka at {BOOTSTRAP}")

    # Get existing topics
    meta     = admin.list_topics(timeout=10)
    existing = set(meta.topics.keys())

    to_create = [t for t in TOPICS_TO_CREATE if t.topic not in existing]

    if not to_create:
        log.info("All topics already exist. Nothing to create.")
        return

    futures = admin.create_topics(to_create)
    for topic, future in futures.items():
        try:
            future.result()
            log.info(f"✅  Created topic: {topic}")
        except Exception as e:
            log.error(f"❌  Failed to create {topic}: {e}")

    log.info("Topic initialization complete.")


if __name__ == "__main__":
    main()
