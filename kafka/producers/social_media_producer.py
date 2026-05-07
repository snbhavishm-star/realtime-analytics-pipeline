"""
kafka/producers/social_media_producer.py
Streams social media mentions & sentiment (Twitter/X API v2 + simulated).
"""

import json, time, logging, os, random, hashlib
from datetime import datetime, timezone
from confluent_kafka import Producer
from kafka.config.kafka_config import TOPICS, get_producer_config

log = logging.getLogger("SocialProducer")
logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")

TRACKED_TERMS = ["#AI", "#stocks", "#weather", "#crypto", "$AAPL", "$NVDA",
                 "#climatechange", "#EV", "#Fed", "#inflation"]

PLATFORMS = ["twitter", "reddit", "linkedin", "mastodon"]

SAMPLE_TEXTS = [
    "NVDA hitting all-time highs! AI wave is unstoppable 🚀 #stocks #AI",
    "This storm is brutal. Stay safe everyone #weather",
    "Fed rate decision tomorrow will shake markets #Fed #inflation",
    "Bitcoin breaking resistance at 70k! LFG #crypto",
    "AAPL earnings beat expectations again $AAPL",
    "Climate data shows record temperatures this quarter #climatechange",
    "EV adoption accelerating faster than analysts predicted #EV",
    "Buying the dip on tech stocks right now #stocks",
    "AI replacing jobs or creating them? Big debate #AI",
    "Market correction incoming, hedge accordingly",
]

SENTIMENT_MAP = {
    "positive": ["🚀", "beat", "highs", "accelerating", "buying", "creating"],
    "negative": ["brutal", "correction", "replacing", "shake", "dip"],
}


def classify_sentiment(text: str) -> tuple[str, float]:
    text_lower = text.lower()
    pos = sum(1 for w in SENTIMENT_MAP["positive"] if w in text_lower)
    neg = sum(1 for w in SENTIMENT_MAP["negative"] if w in text_lower)
    if pos > neg:
        return "positive", round(random.uniform(0.6, 0.95), 3)
    elif neg > pos:
        return "negative", round(random.uniform(0.55, 0.90), 3)
    return "neutral", round(random.uniform(0.4, 0.65), 3)


def generate_social_event() -> dict:
    text     = random.choice(SAMPLE_TEXTS)
    platform = random.choice(PLATFORMS)
    term     = random.choice(TRACKED_TERMS)
    sentiment, score = classify_sentiment(text)
    post_id  = hashlib.md5(f"{text}{time.time()}".encode()).hexdigest()[:16]

    return {
        "event_type":       "social_media",
        "timestamp":        datetime.now(timezone.utc).isoformat(),
        "platform":         platform,
        "post_id":          post_id,
        "tracked_term":     term,
        "text":             text,
        "text_length":      len(text),
        "sentiment":        sentiment,
        "sentiment_score":  score,
        "language":         "en",
        "likes":            random.randint(0, 5000),
        "reposts":          random.randint(0, 1000),
        "replies":          random.randint(0, 200),
        "reach":            random.randint(100, 500000),
        "is_verified":      random.random() < 0.1,
        "follower_count":   random.randint(10, 2000000),
        "hashtags":         [t for t in text.split() if t.startswith("#")],
        "cashtags":         [t for t in text.split() if t.startswith("$")],
        "source":           "simulated",
    }


def run():
    producer = Producer(get_producer_config("social-producer"))
    topic    = TOPICS["social"]
    log.info(f"Social producer started → topic: {topic}")

    while True:
        # Burst: simulate 10-30 posts per cycle
        batch_size = random.randint(10, 30)
        for _ in range(batch_size):
            event = generate_social_event()
            producer.produce(
                topic = topic,
                key   = event["tracked_term"].encode(),
                value = json.dumps(event).encode(),
            )
        producer.flush()
        log.info(f"Published {batch_size} social events")
        time.sleep(random.uniform(2, 8))   # Variable cadence


if __name__ == "__main__":
    run()
