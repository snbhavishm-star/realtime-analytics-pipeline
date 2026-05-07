# Project Cheat Sheet — Real-Time Analytics Pipeline

## ⚡ One-Command Start
```bash
cd realtime-pipeline
cp .env.example .env          # edit with your API keys
chmod +x scripts/*.sh
./scripts/start_pipeline.sh
```

## 🌐 Service URLs (after docker-compose up)
| Service            | URL                        | Credentials            |
|--------------------|----------------------------|------------------------|
| Streamlit Dashboard| http://localhost:8501      | —                      |
| Kafka UI           | http://localhost:8080      | —                      |
| Spark Master UI    | http://localhost:9090      | —                      |
| Spark Worker UI    | http://localhost:9091      | —                      |
| Schema Registry    | http://localhost:8081      | —                      |
| PostgreSQL         | localhost:5432             | admin / pipeline_secret|
| MongoDB            | localhost:27017            | —                      |

## 📦 Key Files
```
kafka/producers/
  weather_producer.py      → Polls OpenWeatherMap, 60s intervals, 8 cities
  stock_producer.py        → yfinance, 5s intervals, 20 symbols + 3 indices
  traffic_producer.py      → HERE Maps / simulated, 30s, 6 zones
  social_media_producer.py → Twitter/simulated, 2-8s bursts, 10 tracked terms
  iot_producer.py          → 50+ simulated sensors, 2s, anomaly injection

spark/jobs/
  master_stream_job.py     → Single Spark submit that runs ALL 5 streams

dashboard/streamlit/
  app.py                   → 6-panel live dashboard (Weather/Stocks/Traffic/Social/IoT/Overview)

dashboard/powerbi/
  README.md                → Step-by-step guide for 5 Power BI visualizations

storage/postgresql/init.sql → 7 tables + indexes
storage/mongodb/setup.js    → Collections + TTL indexes + validation
storage/azure_sql/init.sql  → 4 tables + 2 Power BI views

docker/docker-compose.yml   → 15+ services, health checks, named volumes
```

## 🔧 Manual Commands

### Submit Spark job manually
```bash
docker exec spark-master spark-submit \
  --master spark://spark-master:7077 \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,org.postgresql:postgresql:42.7.1,org.mongodb.spark:mongo-spark-connector_2.12:10.3.0 \
  /app/spark/jobs/master_stream_job.py
```

### Watch pipeline health
```bash
python scripts/pipeline_monitor.py
```

### Create Kafka topics manually
```bash
python scripts/init_topics.py
```

### Connect to PostgreSQL
```bash
docker exec -it postgresql psql -U admin -d pipeline_db
```

### Check MongoDB collections
```bash
docker exec -it mongodb mongosh pipeline_db --eval "db.getCollectionNames()"
```

### View live Kafka messages
```bash
docker exec kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic realtime.weather.raw \
  --from-beginning | python -m json.tool | head -60
```

## 🗃 Data Flow Summary

| Source  | Kafka Topic           | Spark Output                         | PostgreSQL     | MongoDB                  | Azure SQL          |
|---------|-----------------------|--------------------------------------|----------------|--------------------------|--------------------|
| Weather | realtime.weather.raw  | 10-min city aggs, heat index, comfort| weather_raw    | weather_aggregated       | weather_alerts     |
| Stocks  | realtime.stocks.raw   | 5-min OHLCV candles, large movers    | stock_ticks    | stock_candles_5m         | stock_large_movers |
| Traffic | realtime.traffic.raw  | Zone jam factor aggs, speed score    | traffic_events | traffic_zone_aggregated  | —                  |
| Social  | realtime.social.raw   | Sentiment trend, engagement score    | social_posts   | social_posts_full        | —                  |
| IoT     | realtime.iot.raw      | 1-min sensor stats, anomaly alerts   | iot_readings   | iot_sensor_stats         | iot_anomaly_alerts |

## 📊 Power BI Setup (Quick)
1. Azure SQL → Power BI Desktop (DirectQuery mode)
2. PostgreSQL → Power BI via on-premises gateway (Import, 15-min refresh)
3. 5 dashboards: Weather Intelligence, Stock Monitor, Traffic Intelligence, Social Sentiment, IoT Anomaly Monitor
4. See `dashboard/powerbi/README.md` for full DAX measures and visual specs

## 🐛 Troubleshooting

| Problem                        | Fix                                                        |
|--------------------------------|------------------------------------------------------------|
| Kafka not ready                | Wait 30s after `docker-compose up`, check `kafka-ui`      |
| Spark job fails immediately    | Check checkpoint dir permissions: `chmod 777 /tmp/spark-checkpoints` |
| PostgreSQL connection refused  | Verify `POSTGRES_PASSWORD` matches in `.env`               |
| Weather producer 401 error     | Set `OPENWEATHER_API_KEY` in `.env`                        |
| Streamlit shows empty charts   | Wait ~2 minutes for first batch of records to arrive       |
| Azure SQL timeout              | Check JDBC URL format, ensure firewall allows your IP      |

## 🧩 Extending the Pipeline

### Add a new data source
1. Create `kafka/producers/your_producer.py` following existing pattern
2. Add topic to `kafka/config/kafka_config.py`
3. Add schema to `spark/utils/schema_definitions.py`
4. Add processing function to `spark/jobs/master_stream_job.py`
5. Add tables to `storage/postgresql/init.sql`
6. Add Docker service to `docker/docker-compose.yml`

### Add ML to Spark
```python
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.regression import LinearRegression

# In your foreachBatch handler:
def predict_batch(df, epoch_id):
    assembler = VectorAssembler(inputCols=["temperature","humidity"], outputCol="features")
    model = LinearRegression.load("/models/weather_model")
    predictions = model.transform(assembler.transform(df))
    write_jdbc(predictions, PG_URL, "weather_predictions", PG_OPTS)
```
