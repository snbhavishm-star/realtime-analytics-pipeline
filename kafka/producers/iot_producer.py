"""
kafka/producers/iot_producer.py
Simulates 50+ IoT sensors across smart buildings, factories, and smart city infra.
Publishes at high frequency (1-5s intervals) to stress-test the pipeline.
"""

import json, time, logging, random, math
from datetime import datetime, timezone
from confluent_kafka import Producer
from kafka.config.kafka_config import TOPICS, get_producer_config

log = logging.getLogger("IoTProducer")
logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")

# Sensor registry
SENSORS = []

def _register_sensors():
    global SENSORS
    # Smart building sensors
    for floor in range(1, 11):
        for room in ["A", "B", "C"]:
            SENSORS.append({
                "sensor_id":   f"BLDG-F{floor:02d}-{room}-TEMP",
                "type":        "temperature",
                "location":    "smart_building",
                "floor":       floor,
                "room":        f"{floor}{room}",
                "unit":        "celsius",
                "normal_range": (18.0, 26.0),
                "anomaly_prob": 0.02,
            })
            SENSORS.append({
                "sensor_id":   f"BLDG-F{floor:02d}-{room}-CO2",
                "type":        "co2",
                "location":    "smart_building",
                "floor":       floor,
                "unit":        "ppm",
                "normal_range": (400, 1000),
                "anomaly_prob": 0.03,
            })

    # Factory / industrial sensors
    for machine_id in range(1, 21):
        SENSORS.append({
            "sensor_id":    f"FACTORY-M{machine_id:03d}-VIB",
            "type":         "vibration",
            "location":     "factory_floor",
            "machine_id":   machine_id,
            "unit":         "mm/s",
            "normal_range": (0.0, 4.5),
            "anomaly_prob": 0.05,   # Higher failure rate for demo
        })
        SENSORS.append({
            "sensor_id":    f"FACTORY-M{machine_id:03d}-TEMP",
            "type":         "temperature",
            "location":     "factory_floor",
            "machine_id":   machine_id,
            "unit":         "celsius",
            "normal_range": (60.0, 95.0),
            "anomaly_prob": 0.04,
        })

    # Smart city sensors
    for pole_id in range(1, 16):
        SENSORS.append({
            "sensor_id":   f"CITY-POLE{pole_id:03d}-AQI",
            "type":        "air_quality",
            "location":    "smart_city",
            "unit":        "aqi",
            "normal_range": (0, 100),
            "anomaly_prob": 0.03,
        })
        SENSORS.append({
            "sensor_id":   f"CITY-POLE{pole_id:03d}-NOISE",
            "type":        "noise",
            "location":    "smart_city",
            "unit":        "dB",
            "normal_range": (40, 75),
            "anomaly_prob": 0.04,
        })

_register_sensors()


def generate_reading(sensor: dict, t: float) -> dict:
    lo, hi = sensor["normal_range"]
    # Sine wave to simulate realistic patterns (diurnal cycles etc.)
    base_val   = (lo + hi) / 2 + (hi - lo) / 4 * math.sin(t / 3600 * math.pi)
    noise      = random.gauss(0, (hi - lo) * 0.03)
    is_anomaly = random.random() < sensor["anomaly_prob"]

    if is_anomaly:
        # Anomaly: spike above normal range
        raw_val = hi * random.uniform(1.2, 1.8)
    else:
        raw_val = max(lo, min(hi, base_val + noise))

    return {
        "event_type":    "iot",
        "timestamp":     datetime.now(timezone.utc).isoformat(),
        "sensor_id":     sensor["sensor_id"],
        "sensor_type":   sensor["type"],
        "location":      sensor["location"],
        "value":         round(raw_val, 4),
        "unit":          sensor["unit"],
        "is_anomaly":    is_anomaly,
        "anomaly_score": round(min(1.0, (raw_val - hi) / hi) if is_anomaly else 0.0, 3),
        "battery_pct":   round(random.uniform(70, 100), 1),
        "signal_rssi":   random.randint(-90, -40),
        "fw_version":    "2.3.1",
        "source":        "iot_simulator",
    }


def run():
    producer = Producer(get_producer_config("iot-producer"))
    topic    = TOPICS["iot"]
    log.info(f"IoT producer started — {len(SENSORS)} sensors → topic: {topic}")

    cycle = 0
    while True:
        t = time.time()
        batch = []
        # Publish all sensors every cycle
        for sensor in SENSORS:
            event = generate_reading(sensor, t)
            producer.produce(
                topic = topic,
                key   = sensor["sensor_id"].encode(),
                value = json.dumps(event).encode(),
            )
            if event["is_anomaly"]:
                log.warning(f"⚠️  ANOMALY: {sensor['sensor_id']} = {event['value']} {sensor['unit']}")
            batch.append(event)

        producer.flush()
        anomalies = sum(1 for e in batch if e["is_anomaly"])
        log.info(f"Cycle {cycle}: {len(batch)} readings | {anomalies} anomalies")
        cycle += 1
        time.sleep(2)


if __name__ == "__main__":
    run()
