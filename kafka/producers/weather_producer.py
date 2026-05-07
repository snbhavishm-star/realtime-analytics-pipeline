"""
kafka/producers/weather_producer.py
Polls OpenWeatherMap API every 60s for multiple cities and publishes to Kafka.
"""

import json
import time
import logging
import os
from datetime import datetime, timezone

import requests
from confluent_kafka import Producer, KafkaException
from kafka.config.kafka_config import TOPICS, get_producer_config

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
log = logging.getLogger("WeatherProducer")

# Cities to monitor
CITIES = [
    {"name": "New York",  "lat": 40.7128,  "lon": -74.0060},
    {"name": "London",    "lat": 51.5074,  "lon": -0.1278},
    {"name": "Tokyo",     "lat": 35.6762,  "lon": 139.6503},
    {"name": "Sydney",    "lat": -33.8688, "lon": 151.2093},
    {"name": "Dubai",     "lat": 25.2048,  "lon": 55.2708},
    {"name": "Kochi",     "lat": 9.9312,   "lon": 76.2673},
    {"name": "Singapore", "lat": 1.3521,   "lon": 103.8198},
    {"name": "Chicago",   "lat": 41.8781,  "lon": -87.6298},
]

POLL_INTERVAL_SECONDS = 60
API_KEY = os.getenv("OPENWEATHER_API_KEY", "YOUR_API_KEY")
BASE_URL = "https://api.openweathermap.org/data/2.5/weather"


def fetch_weather(city: dict) -> dict | None:
    """Fetch current weather for a city and return normalized payload."""
    try:
        resp = requests.get(BASE_URL, params={
            "lat":   city["lat"],
            "lon":   city["lon"],
            "appid": API_KEY,
            "units": "metric",
        }, timeout=10)
        resp.raise_for_status()
        data = resp.json()

        return {
            "event_type":   "weather",
            "timestamp":    datetime.now(timezone.utc).isoformat(),
            "city":         city["name"],
            "lat":          city["lat"],
            "lon":          city["lon"],
            "temperature":  data["main"]["temp"],
            "feels_like":   data["main"]["feels_like"],
            "temp_min":     data["main"]["temp_min"],
            "temp_max":     data["main"]["temp_max"],
            "humidity":     data["main"]["humidity"],
            "pressure":     data["main"]["pressure"],
            "wind_speed":   data["wind"]["speed"],
            "wind_deg":     data["wind"].get("deg", 0),
            "visibility":   data.get("visibility", 0),
            "clouds":       data["clouds"]["all"],
            "weather_main": data["weather"][0]["main"],
            "weather_desc": data["weather"][0]["description"],
            "weather_icon": data["weather"][0]["icon"],
            "rain_1h":      data.get("rain", {}).get("1h", 0.0),
            "snow_1h":      data.get("snow", {}).get("1h", 0.0),
            "uv_index":     None,          # Fetched separately via /uvi endpoint
            "aqi":          None,          # Fetched separately via /air_pollution
            "sunrise":      data["sys"]["sunrise"],
            "sunset":       data["sys"]["sunset"],
            "source":       "openweathermap",
        }
    except requests.RequestException as e:
        log.error(f"Weather fetch failed for {city['name']}: {e}")
        return None


def delivery_report(err, msg):
    if err:
        log.error(f"Delivery failed: {err}")
    else:
        log.debug(f"Delivered to {msg.topic()} [{msg.partition()}] @ offset {msg.offset()}")


def run():
    producer = Producer(get_producer_config("weather-producer"))
    topic    = TOPICS["weather"]
    log.info(f"Weather producer started → topic: {topic}")

    while True:
        for city in CITIES:
            payload = fetch_weather(city)
            if payload:
                key = city["name"].replace(" ", "_").lower()
                producer.produce(
                    topic    = topic,
                    key      = key.encode(),
                    value    = json.dumps(payload).encode(),
                    callback = delivery_report,
                )
                log.info(f"Produced: {city['name']} | {payload['temperature']}°C | {payload['weather_desc']}")

        producer.poll(0)      # Trigger delivery callbacks
        producer.flush()
        log.info(f"Batch sent. Sleeping {POLL_INTERVAL_SECONDS}s …")
        time.sleep(POLL_INTERVAL_SECONDS)


if __name__ == "__main__":
    run()
