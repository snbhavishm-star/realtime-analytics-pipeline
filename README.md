# 🚀 Real-Time Multi-Source Data Analytics Pipeline
### Kafka + Spark Streaming + Azure | Weather · Stocks · Traffic · Social Media · IoT

---

## 🏗 Architecture Overview

```
DATA SOURCES          KAFKA LAYER          SPARK STREAMING       STORAGE              VISUALIZATION
──────────────        ───────────          ───────────────       ───────────          ─────────────
Weather API    ──▶    weather-topic   ──▶                   ──▶  PostgreSQL      ──▶  Power BI
Stock API      ──▶    stocks-topic    ──▶  Spark Structured  ──▶  MongoDB         ──▶  Streamlit
Traffic API    ──▶    traffic-topic   ──▶  Streaming         ──▶  Azure SQL DB    ──▶  Dashboard
Social Media   ──▶    social-topic    ──▶  (Aggregations,    ──▶  Azure Blob      ──▶
IoT Sensors    ──▶    iot-topic       ──▶   Enrichment,ML)   ──▶  (Parquet/Delta) ──▶
                      ───────────                                 ───────────
                      Zookeeper
                      Schema Registry
                      Kafka Connect
```

## 📁 Project Structure

```
realtime-pipeline/
├── kafka/
│   ├── producers/
│   │   ├── weather_producer.py        # OpenWeatherMap API → Kafka
│   │   ├── stock_producer.py          # Alpha Vantage/yfinance → Kafka
│   │   ├── traffic_producer.py        # HERE/TomTom API → Kafka
│   │   ├── social_media_producer.py   # Twitter/Reddit API → Kafka
│   │   └── iot_producer.py            # Simulated IoT sensors → Kafka
│   └── config/
│       └── kafka_config.py
├── spark/
│   ├── jobs/
│   │   ├── weather_stream_job.py
│   │   ├── stock_stream_job.py
│   │   ├── traffic_stream_job.py
│   │   ├── social_stream_job.py
│   │   └── iot_stream_job.py
│   └── utils/
│       ├── spark_session.py
│       └── schema_definitions.py
├── storage/
│   ├── postgresql/
│   │   └── init.sql
│   ├── mongodb/
│   │   └── setup.js
│   └── azure_sql/
│       └── init.sql
├── dashboard/
│   ├── streamlit/
│   │   ├── app.py                     # Main Streamlit dashboard
│   │   └── components/
│   └── powerbi/
│       └── README.md                  # Power BI setup guide
├── docker/
│   ├── docker-compose.yml             # Full stack orchestration
│   ├── Dockerfile.spark
│   └── Dockerfile.dashboard
├── config/
│   └── settings.py
├── scripts/
│   ├── start_pipeline.sh
│   └── stop_pipeline.sh
└── requirements.txt
```

## 🚀 Quick Start

### Prerequisites
- Docker & Docker Compose
- Python 3.10+
- Azure account (for Azure SQL + Blob)
- API Keys: OpenWeatherMap, Alpha Vantage, HERE Maps, Twitter Bearer Token

### 1. Clone & Configure
```bash
git clone <your-repo>
cd realtime-pipeline
cp config/settings.example.py config/settings.py
# Fill in your API keys and connection strings
```

### 2. Start All Services
```bash
chmod +x scripts/start_pipeline.sh
./scripts/start_pipeline.sh
```

### 3. Access Dashboards
| Service | URL |
|---------|-----|
| Streamlit Dashboard | http://localhost:8501 |
| Kafka UI | http://localhost:8080 |
| Spark Master UI | http://localhost:9090 |

---

## 🔑 Environment Variables

```env
# Kafka
KAFKA_BOOTSTRAP_SERVERS=localhost:9092

# APIs
OPENWEATHER_API_KEY=your_key
ALPHA_VANTAGE_API_KEY=your_key
HERE_API_KEY=your_key
TWITTER_BEARER_TOKEN=your_token

# PostgreSQL
POSTGRES_HOST=localhost
POSTGRES_DB=pipeline_db
POSTGRES_USER=admin
POSTGRES_PASSWORD=your_password

# MongoDB
MONGO_URI=mongodb://localhost:27017/pipeline_db

# Azure
AZURE_SQL_CONNECTION_STRING=your_connection_string
AZURE_STORAGE_CONNECTION_STRING=your_connection_string
```
