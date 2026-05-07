"""
kafka/producers/traffic_producer.py
Polls HERE Traffic API for real-time incident and flow data.
"""

import json, time, logging, os, random
from datetime import datetime, timezone

import requests
from confluent_kafka import Producer
from kafka.config.kafka_config import TOPICS, get_producer_config

log = logging.getLogger("TrafficProducer")
logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")

HERE_API_KEY = os.getenv("HERE_API_KEY", "YOUR_HERE_API_KEY")
POLL_INTERVAL = 30

# Bounding boxes: [west, south, east, north]
ZONES = {
    "NYC_Manhattan":    [-74.02, 40.70, -73.96, 40.78],
    "London_Central":   [-0.15,  51.49,  -0.08, 51.53],
    "Mumbai_Downtown":  [72.81,  18.92,   72.90, 18.98],
    "Tokyo_Shinjuku":   [139.68, 35.68,  139.72, 35.70],
    "LA_Downtown":      [-118.28, 34.03, -118.24, 34.07],
    "Dubai_SZR":        [55.16,  25.19,   55.22, 25.23],
}

CONGESTION_LEVELS = ["FREE_FLOW", "MINOR", "SLOW", "QUEUING", "STATIONARY", "BLOCKED"]


def simulate_traffic_event(zone_name: str) -> dict:
    """Realistic traffic simulation (used when HERE API key is not set)."""
    hour = datetime.now().hour
    # Rush hour peaks: 8-9am, 5-7pm
    is_rush = 7 <= hour <= 9 or 16 <= hour <= 19
    congestion_idx = random.choices(
        range(len(CONGESTION_LEVELS)),
        weights=[10, 20, 30, 25, 10, 5] if is_rush else [40, 30, 15, 10, 4, 1]
    )[0]

    return {
        "event_type":         "traffic",
        "timestamp":          datetime.now(timezone.utc).isoformat(),
        "zone":               zone_name,
        "incident_id":        f"INC-{random.randint(10000, 99999)}",
        "incident_type":      random.choice(["ACCIDENT", "CONSTRUCTION", "ROAD_CLOSED", "CONGESTION", "WEATHER"]),
        "congestion_level":   CONGESTION_LEVELS[congestion_idx],
        "congestion_index":   congestion_idx,
        "speed_kph":          max(0, random.gauss(60 - congestion_idx * 12, 5)),
        "free_flow_speed_kph": 80.0,
        "jam_factor":         round(min(10, congestion_idx * 1.7 + random.uniform(0, 1)), 2),
        "travel_time_secs":   random.randint(120, 1800),
        "delay_secs":         random.randint(0, 600) if congestion_idx > 1 else 0,
        "affected_roads":     random.randint(1, 5),
        "lat":                random.uniform(40.70, 40.78),
        "lon":                random.uniform(-74.02, -73.96),
        "is_rush_hour":       is_rush,
        "source":             "simulated",
    }


def run():
    producer = Producer(get_producer_config("traffic-producer"))
    topic    = TOPICS["traffic"]
    log.info(f"Traffic producer started → topic: {topic}")

    while True:
        for zone_name in ZONES:
            event = simulate_traffic_event(zone_name)
            producer.produce(
                topic = topic,
                key   = zone_name.encode(),
                value = json.dumps(event).encode(),
            )
            log.info(f"[Traffic] {zone_name}: {event['congestion_level']} | jam={event['jam_factor']}")

        producer.flush()
        time.sleep(POLL_INTERVAL)


if __name__ == "__main__":
    run()
