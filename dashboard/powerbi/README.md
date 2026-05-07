# Power BI Dashboard Setup Guide

## Overview
Power BI connects to **Azure SQL** (for alerts + compliance views) and optionally
to **PostgreSQL** via the on-premises gateway.

---

## 5 Recommended Visualizations

### 1. 🌡 Weather Intelligence Dashboard
**Data Source:** PostgreSQL `weather_raw` + `weather_alerts`

| Visual | Type | Fields |
|--------|------|--------|
| Temperature Trend | Line Chart | city, timestamp, temperature |
| City Comparison | Clustered Bar | city, avg_temp, avg_humidity |
| Extreme Weather Alerts | Table | city, alert_type, temperature, timestamp |
| Comfort Levels | Donut | comfort_level, count |
| Global Weather Map | Map Visual | lat, lon, temperature (bubble size) |

**DAX Measures:**
```dax
Avg Temp 24h = CALCULATE(
    AVERAGE(weather_raw[temperature]),
    DATESINPERIOD(weather_raw[timestamp], NOW(), -24, HOUR)
)

Heat Alert Count = CALCULATE(
    COUNTROWS(weather_alerts),
    weather_alerts[alert_type] = "weather_extreme"
)
```

---

### 2. 📈 Stock Market Monitor
**Data Source:** Azure SQL `stock_large_movers` + `vw_stock_movers_today`

| Visual | Type | Fields |
|--------|------|--------|
| Large Movers Table | Matrix | symbol, change_pct, price, volume |
| Sector Performance | Treemap | sector, sum_volume, avg_change_pct |
| Sentiment Gauge | KPI | avg_sentiment_score |
| Price Sparklines | Line | symbol, timestamp, price |
| Volume by Hour | Column | hour, total_volume |

**DAX:**
```dax
Bullish Pct = DIVIDE(
    COUNTROWS(FILTER(stock_large_movers, stock_large_movers[sentiment] = "bullish")),
    COUNTROWS(stock_large_movers)
) * 100
```

---

### 3. 🚦 Traffic Intelligence
**Data Source:** PostgreSQL `traffic_events`

| Visual | Type | Fields |
|--------|------|--------|
| Jam Factor Heat Map | Matrix | zone (rows), hour (cols), jam_factor (values) |
| Incident Type Distribution | Pie | incident_type, count |
| Rush Hour vs Normal | Stacked Bar | is_rush_hour, congestion_level |
| Zone Speed Gauge | Gauge | zone, avg_speed_kph |
| Traffic Timeline | Line | timestamp, jam_factor, zone filter |

---

### 4. 💬 Social Media Sentiment
**Data Source:** PostgreSQL `social_posts`

| Visual | Type | Fields |
|--------|------|--------|
| Sentiment Trend | Area Chart | timestamp, avg_sentiment_score, tracked_term |
| Term Volume | Word Cloud (custom visual) | tracked_term, count |
| Platform Breakdown | Donut | platform, post_count |
| Reach vs Engagement | Scatter | reach, engagement_score, tracked_term |
| Sentiment Heatmap | Matrix | tracked_term × platform |

---

### 5. 🔌 IoT Anomaly Monitor
**Data Source:** Azure SQL `iot_anomaly_alerts` + `vw_iot_alerts_today`

| Visual | Type | Fields |
|--------|------|--------|
| Anomaly Timeline | Scatter | timestamp, value, sensor_type |
| Anomaly by Location | Stacked Bar | location, sensor_type, anomaly_count |
| Score Distribution | Histogram | anomaly_score |
| Top Sensors | Table | sensor_id, alert_count, max_score |
| Real-time Alert KPI | Card | alerts_last_hour |

---

## Connection Setup

### Azure SQL → Power BI (Direct Query)
1. Open Power BI Desktop
2. Get Data → Azure → Azure SQL Database
3. Server: `yourserver.database.windows.net`
4. Database: `pipeline_db`
5. Mode: **DirectQuery** (for real-time)
6. Tables: `weather_alerts`, `stock_large_movers`, `iot_anomaly_alerts`

### PostgreSQL → Power BI (Import + Scheduled Refresh)
1. Get Data → Database → PostgreSQL
2. Install `Npgsql` driver if prompted
3. Server: `localhost:5432` (or your host)
4. Use Import mode with 15-minute refresh for aggregated data

### Real-Time Streaming Dataset (Power BI Service)
For true real-time gauges, push data via Power BI REST API from Spark:

```python
# In Spark foreachBatch
import requests

def push_to_powerbi(df, epoch_id):
    endpoint = "https://api.powerbi.com/beta/YOUR_DATASET_PUSH_URL"
    rows = df.toJSON().collect()
    requests.post(endpoint, json=[json.loads(r) for r in rows[:100]])
```

---

## Publishing
1. Publish to Power BI Service workspace
2. Set gateway for PostgreSQL data source
3. Configure scheduled refresh (15 min minimum on Pro)
4. Share dashboard link or embed in Streamlit via `<iframe>`
