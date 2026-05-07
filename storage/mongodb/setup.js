// storage/mongodb/setup.js
// Run with: mongosh pipeline_db storage/mongodb/setup.js

const db = db.getSiblingDB("pipeline_db");

// ─── Indexes ──────────────────────────────────────────────────────────────────

// Weather aggregations
db.weather_aggregated.createIndex({ "city": 1, "window_start": -1 });
db.weather_aggregated.createIndex({ "window_start": -1 }, { expireAfterSeconds: 86400 * 7 }); // TTL: 7 days

// Stock candles (time-series style)
db.stock_candles_5m.createIndex({ "symbol": 1, "candle_start": -1 });
db.stock_candles_5m.createIndex({ "candle_start": -1 }, { expireAfterSeconds: 86400 * 30 }); // TTL: 30 days

// Traffic aggregations
db.traffic_zone_aggregated.createIndex({ "zone": 1 });
db.traffic_zone_aggregated.createIndex({ "window.start": -1 });

// Social posts (full documents with arrays)
db.social_posts_full.createIndex({ "tracked_term": 1, "timestamp": -1 });
db.social_posts_full.createIndex({ "platform": 1, "sentiment": 1 });
db.social_posts_full.createIndex({ "hashtags": 1 });
db.social_posts_full.createIndex({ "timestamp": -1 }, { expireAfterSeconds: 86400 * 14 }); // TTL: 14 days

// IoT sensor stats
db.iot_sensor_stats.createIndex({ "sensor_type": 1, "location": 1 });
db.iot_sensor_stats.createIndex({ "window.start": -1 });

print("✅ MongoDB indexes created successfully");

// ─── Schema Validation (optional strict mode) ─────────────────────────────────

db.runCommand({
  collMod: "social_posts_full",
  validator: {
    $jsonSchema: {
      bsonType: "object",
      required: ["timestamp", "platform", "tracked_term", "sentiment"],
      properties: {
        sentiment: { enum: ["positive", "negative", "neutral"] },
        platform:  { bsonType: "string" },
      }
    }
  },
  validationLevel: "moderate"  // "moderate" = only validate inserts + updates of existing docs
});

print("✅ MongoDB schema validation applied");

// ─── Sample dashboard aggregation pipeline ────────────────────────────────────
// Example: Sentiment trend for #AI over last hour

db.social_posts_full.aggregate([
  { $match: {
      tracked_term: "#AI",
      timestamp: { $gte: new Date(Date.now() - 3600000) }
  }},
  { $group: {
      _id: {
          minute: { $dateToString: { format: "%Y-%m-%dT%H:%M", date: "$timestamp" }},
          sentiment: "$sentiment"
      },
      count: { $sum: 1 },
      avg_score: { $avg: "$sentiment_score" },
      total_reach: { $sum: "$reach" }
  }},
  { $sort: { "_id.minute": 1 }}
]);
