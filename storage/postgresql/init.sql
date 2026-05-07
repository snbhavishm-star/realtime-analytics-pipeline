-- storage/postgresql/init.sql
-- Run once on startup to create all tables used by Spark streaming sinks.

-- ─── Extensions ───────────────────────────────────────────────────────────────
CREATE EXTENSION IF NOT EXISTS "uuid-ossp";
CREATE EXTENSION IF NOT EXISTS timescaledb CASCADE;  -- Optional: hypertables for time-series

-- ─── WEATHER ──────────────────────────────────────────────────────────────────

CREATE TABLE IF NOT EXISTS weather_raw (
    id              BIGSERIAL PRIMARY KEY,
    ingested_at     TIMESTAMPTZ DEFAULT NOW(),
    event_type      VARCHAR(20),
    timestamp       TIMESTAMPTZ NOT NULL,
    city            VARCHAR(100) NOT NULL,
    lat             DOUBLE PRECISION,
    lon             DOUBLE PRECISION,
    temperature     DOUBLE PRECISION,
    feels_like      DOUBLE PRECISION,
    temp_min        DOUBLE PRECISION,
    temp_max        DOUBLE PRECISION,
    humidity        INTEGER,
    pressure        INTEGER,
    wind_speed      DOUBLE PRECISION,
    wind_deg        INTEGER,
    visibility      INTEGER,
    clouds          INTEGER,
    weather_main    VARCHAR(50),
    weather_desc    VARCHAR(100),
    rain_1h         DOUBLE PRECISION DEFAULT 0,
    snow_1h         DOUBLE PRECISION DEFAULT 0,
    heat_index      DOUBLE PRECISION,
    comfort_level   VARCHAR(20),
    source          VARCHAR(50)
);

CREATE INDEX IF NOT EXISTS idx_weather_city_ts ON weather_raw (city, timestamp DESC);
CREATE INDEX IF NOT EXISTS idx_weather_ts      ON weather_raw (timestamp DESC);

-- TimescaleDB hypertable (uncomment if extension is installed)
-- SELECT create_hypertable('weather_raw', 'timestamp', if_not_exists => TRUE);

CREATE TABLE IF NOT EXISTS weather_alerts (
    id              BIGSERIAL PRIMARY KEY,
    ingested_at     TIMESTAMPTZ DEFAULT NOW(),
    timestamp       TIMESTAMPTZ,
    city            VARCHAR(100),
    temperature     DOUBLE PRECISION,
    wind_speed      DOUBLE PRECISION,
    weather_main    VARCHAR(50),
    alert_type      VARCHAR(50),
    source          VARCHAR(50)
);

-- ─── STOCKS ───────────────────────────────────────────────────────────────────

CREATE TABLE IF NOT EXISTS stock_ticks (
    id              BIGSERIAL PRIMARY KEY,
    ingested_at     TIMESTAMPTZ DEFAULT NOW(),
    timestamp       TIMESTAMPTZ NOT NULL,
    symbol          VARCHAR(20) NOT NULL,
    sector          VARCHAR(50),
    price           NUMERIC(14, 4),
    open            NUMERIC(14, 4),
    high            NUMERIC(14, 4),
    low             NUMERIC(14, 4),
    close           NUMERIC(14, 4),
    volume          BIGINT,
    prev_close      NUMERIC(14, 4),
    change          NUMERIC(14, 4),
    change_pct      NUMERIC(10, 4),
    vwap_approx     NUMERIC(14, 4),
    price_range_pct NUMERIC(10, 4),
    sentiment       VARCHAR(10),
    source          VARCHAR(50)
);

CREATE INDEX IF NOT EXISTS idx_stock_symbol_ts ON stock_ticks (symbol, timestamp DESC);

CREATE TABLE IF NOT EXISTS stock_large_movers (
    id              BIGSERIAL PRIMARY KEY,
    ingested_at     TIMESTAMPTZ DEFAULT NOW(),
    timestamp       TIMESTAMPTZ,
    symbol          VARCHAR(20),
    price           NUMERIC(14, 4),
    change_pct      NUMERIC(10, 4),
    volume          BIGINT,
    sentiment       VARCHAR(10)
);

-- ─── TRAFFIC ──────────────────────────────────────────────────────────────────

CREATE TABLE IF NOT EXISTS traffic_events (
    id                  BIGSERIAL PRIMARY KEY,
    ingested_at         TIMESTAMPTZ DEFAULT NOW(),
    timestamp           TIMESTAMPTZ NOT NULL,
    zone                VARCHAR(100),
    incident_id         VARCHAR(50),
    incident_type       VARCHAR(50),
    congestion_level    VARCHAR(30),
    congestion_index    INTEGER,
    speed_kph           DOUBLE PRECISION,
    free_flow_speed_kph DOUBLE PRECISION,
    jam_factor          DOUBLE PRECISION,
    travel_time_secs    INTEGER,
    delay_secs          INTEGER,
    lat                 DOUBLE PRECISION,
    lon                 DOUBLE PRECISION,
    is_rush_hour        BOOLEAN,
    speed_score         INTEGER,
    source              VARCHAR(50)
);

CREATE INDEX IF NOT EXISTS idx_traffic_zone_ts ON traffic_events (zone, timestamp DESC);
CREATE INDEX IF NOT EXISTS idx_traffic_jam     ON traffic_events (jam_factor DESC);

-- ─── SOCIAL MEDIA ─────────────────────────────────────────────────────────────

CREATE TABLE IF NOT EXISTS social_posts (
    id               BIGSERIAL PRIMARY KEY,
    ingested_at      TIMESTAMPTZ DEFAULT NOW(),
    timestamp        TIMESTAMPTZ NOT NULL,
    platform         VARCHAR(30),
    post_id          VARCHAR(50) UNIQUE,
    tracked_term     VARCHAR(100),
    text             TEXT,
    text_length      INTEGER,
    sentiment        VARCHAR(10),
    sentiment_score  DOUBLE PRECISION,
    language         VARCHAR(10),
    likes            INTEGER,
    reposts          INTEGER,
    replies          INTEGER,
    reach            BIGINT,
    is_verified      BOOLEAN,
    follower_count   BIGINT,
    engagement_score DOUBLE PRECISION,
    source           VARCHAR(50)
);

CREATE INDEX IF NOT EXISTS idx_social_term_ts    ON social_posts (tracked_term, timestamp DESC);
CREATE INDEX IF NOT EXISTS idx_social_sentiment  ON social_posts (sentiment, timestamp DESC);

-- ─── IOT ──────────────────────────────────────────────────────────────────────

CREATE TABLE IF NOT EXISTS iot_readings (
    id            BIGSERIAL PRIMARY KEY,
    ingested_at   TIMESTAMPTZ DEFAULT NOW(),
    timestamp     TIMESTAMPTZ NOT NULL,
    sensor_id     VARCHAR(100) NOT NULL,
    sensor_type   VARCHAR(50),
    location      VARCHAR(100),
    value         DOUBLE PRECISION,
    unit          VARCHAR(20),
    is_anomaly    BOOLEAN DEFAULT FALSE,
    anomaly_score DOUBLE PRECISION DEFAULT 0,
    battery_pct   DOUBLE PRECISION,
    signal_rssi   INTEGER,
    fw_version    VARCHAR(20),
    source        VARCHAR(50)
);

CREATE INDEX IF NOT EXISTS idx_iot_sensor_ts  ON iot_readings (sensor_id, timestamp DESC);
CREATE INDEX IF NOT EXISTS idx_iot_anomaly    ON iot_readings (is_anomaly, timestamp DESC) WHERE is_anomaly = TRUE;

-- ─── PIPELINE METADATA ────────────────────────────────────────────────────────

CREATE TABLE IF NOT EXISTS pipeline_health (
    id              BIGSERIAL PRIMARY KEY,
    checked_at      TIMESTAMPTZ DEFAULT NOW(),
    source          VARCHAR(50),
    records_last_1m INTEGER,
    records_last_5m INTEGER,
    lag_seconds     DOUBLE PRECISION,
    status          VARCHAR(20)
);
