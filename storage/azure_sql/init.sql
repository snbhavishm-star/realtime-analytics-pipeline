-- storage/azure_sql/init.sql
-- Azure SQL Database schema — stores alerts, large movers, compliance data

-- ─── Weather Alerts ───────────────────────────────────────────────────────────

CREATE TABLE IF NOT EXISTS weather_alerts (
    id              BIGINT IDENTITY(1,1) PRIMARY KEY,
    ingested_at     DATETIME2 DEFAULT GETUTCDATE(),
    timestamp       DATETIME2,
    city            NVARCHAR(100),
    temperature     FLOAT,
    wind_speed      FLOAT,
    weather_main    NVARCHAR(50),
    alert_type      NVARCHAR(50),
    source          NVARCHAR(50)
);

CREATE INDEX idx_wa_city_ts   ON weather_alerts (city, timestamp DESC);
CREATE INDEX idx_wa_alert_type ON weather_alerts (alert_type);

-- ─── Stock Large Movers ───────────────────────────────────────────────────────

CREATE TABLE IF NOT EXISTS stock_large_movers (
    id              BIGINT IDENTITY(1,1) PRIMARY KEY,
    ingested_at     DATETIME2 DEFAULT GETUTCDATE(),
    timestamp       DATETIME2,
    symbol          NVARCHAR(20),
    price           DECIMAL(14, 4),
    change_pct      DECIMAL(10, 4),
    volume          BIGINT,
    sentiment       NVARCHAR(10)
);

CREATE INDEX idx_slm_symbol_ts   ON stock_large_movers (symbol, timestamp DESC);
CREATE INDEX idx_slm_change_pct  ON stock_large_movers (change_pct DESC);

-- ─── IoT Anomaly Alerts ────────────────────────────────────────────────────────

CREATE TABLE IF NOT EXISTS iot_anomaly_alerts (
    id              BIGINT IDENTITY(1,1) PRIMARY KEY,
    ingested_at     DATETIME2 DEFAULT GETUTCDATE(),
    timestamp       DATETIME2,
    sensor_id       NVARCHAR(100),
    sensor_type     NVARCHAR(50),
    location        NVARCHAR(100),
    value           FLOAT,
    unit            NVARCHAR(20),
    anomaly_score   FLOAT,
    battery_pct     FLOAT,
    signal_rssi     INT
);

CREATE INDEX idx_iot_sensor_ts    ON iot_anomaly_alerts (sensor_id, timestamp DESC);
CREATE INDEX idx_iot_location     ON iot_anomaly_alerts (location, timestamp DESC);
CREATE INDEX idx_iot_score        ON iot_anomaly_alerts (anomaly_score DESC);

-- ─── Daily Aggregations (scheduled via Azure Data Factory) ────────────────────

CREATE TABLE IF NOT EXISTS daily_summary (
    id              BIGINT IDENTITY(1,1) PRIMARY KEY,
    summary_date    DATE NOT NULL,
    source_type     NVARCHAR(30) NOT NULL,          -- 'weather','stock','traffic','social','iot'
    total_records   BIGINT,
    anomalies       BIGINT,
    avg_metric      FLOAT,
    max_metric      FLOAT,
    min_metric      FLOAT,
    created_at      DATETIME2 DEFAULT GETUTCDATE(),
    UNIQUE (summary_date, source_type)
);

-- ─── Power BI Friendly Views ──────────────────────────────────────────────────

CREATE OR ALTER VIEW vw_iot_alerts_today AS
SELECT
    sensor_id,
    sensor_type,
    location,
    CAST(timestamp AS DATE)  AS alert_date,
    DATEPART(HOUR, timestamp) AS alert_hour,
    value,
    unit,
    anomaly_score,
    ingested_at
FROM iot_anomaly_alerts
WHERE timestamp >= CAST(GETUTCDATE() AS DATE);

GO

CREATE OR ALTER VIEW vw_stock_movers_today AS
SELECT
    symbol,
    timestamp,
    price,
    change_pct,
    volume,
    sentiment,
    ABS(change_pct) AS abs_change_pct
FROM stock_large_movers
WHERE timestamp >= CAST(GETUTCDATE() AS DATE)
ORDER BY ABS(change_pct) DESC
OFFSET 0 ROWS;

GO
