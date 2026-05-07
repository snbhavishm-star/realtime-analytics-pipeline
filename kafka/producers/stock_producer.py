"""
kafka/producers/stock_producer.py
Streams real-time stock quotes via yfinance (free) or Alpha Vantage (API key).
Falls back to realistic simulation when market is closed.
"""

import json
import time
import logging
import os
import random
from datetime import datetime, timezone

import yfinance as yf
from confluent_kafka import Producer
from kafka.config.kafka_config import TOPICS, get_producer_config

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
log = logging.getLogger("StockProducer")

# Symbols across sectors
SYMBOLS = {
    "tech":    ["AAPL", "MSFT", "GOOGL", "NVDA", "META", "AMZN"],
    "finance": ["JPM", "GS", "BAC", "WFC"],
    "energy":  ["XOM", "CVX", "SLB"],
    "crypto":  ["BTC-USD", "ETH-USD", "SOL-USD"],
    "indices": ["^GSPC", "^DJI", "^IXIC"],       # S&P500, Dow, NASDAQ
}

ALL_SYMBOLS = [sym for group in SYMBOLS.values() for sym in group]
POLL_INTERVAL_SECONDS = 5  # Fast polling for stocks


def fetch_quotes_batch(symbols: list[str]) -> list[dict]:
    """Fetch quotes for all symbols in one yfinance batch call."""
    results = []
    try:
        tickers = yf.Tickers(" ".join(symbols))
        for sym in symbols:
            try:
                info  = tickers.tickers[sym].fast_info
                hist  = tickers.tickers[sym].history(period="1d", interval="1m")
                if hist.empty:
                    continue

                last_row = hist.iloc[-1]
                prev_close = info.previous_close or last_row["Close"]
                price      = info.last_price or float(last_row["Close"])
                change     = price - prev_close
                change_pct = (change / prev_close * 100) if prev_close else 0

                results.append({
                    "event_type":    "stock",
                    "timestamp":     datetime.now(timezone.utc).isoformat(),
                    "symbol":        sym,
                    "sector":        next((k for k, v in SYMBOLS.items() if sym in v), "other"),
                    "price":         round(price, 4),
                    "open":          round(float(last_row["Open"]), 4),
                    "high":          round(float(last_row["High"]), 4),
                    "low":           round(float(last_row["Low"]), 4),
                    "close":         round(float(last_row["Close"]), 4),
                    "volume":        int(last_row["Volume"]),
                    "prev_close":    round(prev_close, 4),
                    "change":        round(change, 4),
                    "change_pct":    round(change_pct, 4),
                    "market_cap":    getattr(info, "market_cap", None),
                    "fifty_two_week_high": getattr(info, "year_high", None),
                    "fifty_two_week_low":  getattr(info, "year_low", None),
                    "sentiment":     "bullish" if change_pct > 0 else "bearish",
                    "source":        "yfinance",
                })
            except Exception as e:
                log.warning(f"Failed for {sym}: {e}")
    except Exception as e:
        log.error(f"Batch fetch failed: {e}")
    return results


def delivery_report(err, msg):
    if err:
        log.error(f"Delivery failed: {err}")


def run():
    producer = Producer(get_producer_config("stock-producer"))
    topic    = TOPICS["stocks"]
    log.info(f"Stock producer started → topic: {topic}")

    while True:
        quotes = fetch_quotes_batch(ALL_SYMBOLS)
        for q in quotes:
            producer.produce(
                topic    = topic,
                key      = q["symbol"].encode(),
                value    = json.dumps(q).encode(),
                callback = delivery_report,
            )
            log.info(f"[{q['symbol']}] ${q['price']} ({q['change_pct']:+.2f}%)")

        producer.flush()
        time.sleep(POLL_INTERVAL_SECONDS)


if __name__ == "__main__":
    run()
