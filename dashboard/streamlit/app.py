"""
dashboard/streamlit/app.py
─────────────────────────────────────────────────────────────────────────────
Real-Time Analytics Dashboard — 5 panels: Weather · Stocks · Traffic · Social · IoT
Reads from PostgreSQL (raw) and MongoDB (aggregations) live every N seconds.
─────────────────────────────────────────────────────────────────────────────
"""

import os
import time
import logging
from datetime import datetime, timedelta

import pandas as pd
import numpy as np
import streamlit as st
import plotly.graph_objects as go
import plotly.express as px
from plotly.subplots import make_subplots
import psycopg2
from pymongo import MongoClient

# ─── Page Config ──────────────────────────────────────────────────────────────

st.set_page_config(
    page_title  = "Real-Time Analytics Pipeline",
    page_icon   = "⚡",
    layout      = "wide",
    initial_sidebar_state = "expanded",
)

# ─── Theme ────────────────────────────────────────────────────────────────────

COLORS = {
    "bg":        "#0D1117",
    "card":      "#161B22",
    "border":    "#30363D",
    "accent":    "#58A6FF",
    "green":     "#3FB950",
    "red":       "#F85149",
    "yellow":    "#D29922",
    "purple":    "#BC8CFF",
    "orange":    "#FFA657",
}

st.markdown(f"""
<style>
    .stApp {{ background: {COLORS['bg']}; color: #E6EDF3; }}
    .metric-card {{
        background: {COLORS['card']};
        border: 1px solid {COLORS['border']};
        border-radius: 10px;
        padding: 16px;
        text-align: center;
    }}
    .metric-value {{ font-size: 2rem; font-weight: 700; }}
    .metric-label {{ font-size: 0.8rem; color: #8B949E; text-transform: uppercase; letter-spacing: 1px; }}
    .panel-header  {{ font-size: 1.1rem; font-weight: 600; color: {COLORS['accent']}; margin-bottom: 12px; }}
    div[data-testid="stSidebarNav"] {{ background: {COLORS['card']}; }}
</style>
""", unsafe_allow_html=True)

# ─── DB Connections ───────────────────────────────────────────────────────────

@st.cache_resource
def get_pg_conn():
    return psycopg2.connect(
        host     = os.getenv("POSTGRES_HOST",     "postgresql"),
        database = os.getenv("POSTGRES_DB",       "pipeline_db"),
        user     = os.getenv("POSTGRES_USER",     "admin"),
        password = os.getenv("POSTGRES_PASSWORD", "password"),
    )

@st.cache_resource
def get_mongo_client():
    return MongoClient(os.getenv("MONGO_URI", "mongodb://mongodb:27017/"))["pipeline_db"]

def pg_query(sql: str, params=None) -> pd.DataFrame:
    try:
        conn = get_pg_conn()
        conn.autocommit = True
        return pd.read_sql(sql, conn, params=params)
    except Exception as e:
        st.error(f"PostgreSQL error: {e}")
        return pd.DataFrame()

def mongo_query(collection: str, pipeline: list) -> pd.DataFrame:
    try:
        client = get_mongo_client()
        results = list(client[collection].aggregate(pipeline))
        return pd.DataFrame(results)
    except Exception as e:
        st.error(f"MongoDB error: {e}")
        return pd.DataFrame()

# ─── Sidebar ──────────────────────────────────────────────────────────────────

with st.sidebar:
    st.markdown("### ⚡ Pipeline Control")
    refresh_rate = st.slider("Refresh (seconds)", 5, 60, 15)
    time_window  = st.selectbox("Time Window", ["Last 1 hour", "Last 6 hours", "Last 24 hours"])
    selected_tab = st.radio("Panel", ["🌤 Weather", "📈 Stocks", "🚦 Traffic", "💬 Social", "🔌 IoT", "📊 Overview"])
    st.markdown("---")
    auto_refresh = st.checkbox("Auto Refresh", value=True)
    st.caption(f"Last updated: {datetime.now().strftime('%H:%M:%S')}")

window_map = {"Last 1 hour": "1 hour", "Last 6 hours": "6 hours", "Last 24 hours": "24 hours"}
WINDOW     = window_map[time_window]

# ─── HEADER ───────────────────────────────────────────────────────────────────

st.markdown("# ⚡ Real-Time Data Analytics Pipeline")
st.markdown("**Kafka + Spark Streaming + PostgreSQL + MongoDB + Azure SQL**")

# Pipeline health metrics row
hcols = st.columns(6)
sources = ["weather", "stocks", "traffic", "social", "iot", "pipeline"]
icons   = ["🌤", "📈", "🚦", "💬", "🔌", "⚡"]

# Fetch record counts
for i, (src, icon) in enumerate(zip(sources[:-1], icons[:-1])):
    table_map = {
        "weather": "weather_raw",
        "stocks":  "stock_ticks",
        "traffic": "traffic_events",
        "social":  "social_posts",
        "iot":     "iot_readings",
    }
    cnt_df = pg_query(f"SELECT COUNT(*) as cnt FROM {table_map[src]} WHERE ingested_at > NOW() - INTERVAL '5 minutes'")
    cnt    = int(cnt_df["cnt"].iloc[0]) if not cnt_df.empty else 0
    with hcols[i]:
        st.markdown(f"""
        <div class="metric-card">
            <div class="metric-value" style="color:{COLORS['accent']}">{icon} {cnt}</div>
            <div class="metric-label">{src} / 5m</div>
        </div>""", unsafe_allow_html=True)

anomaly_df = pg_query("SELECT COUNT(*) as cnt FROM iot_readings WHERE is_anomaly=TRUE AND ingested_at > NOW() - INTERVAL '5 minutes'")
anomaly_cnt = int(anomaly_df["cnt"].iloc[0]) if not anomaly_df.empty else 0
with hcols[5]:
    color = COLORS["red"] if anomaly_cnt > 0 else COLORS["green"]
    st.markdown(f"""
    <div class="metric-card">
        <div class="metric-value" style="color:{color}">⚠ {anomaly_cnt}</div>
        <div class="metric-label">IoT Alerts / 5m</div>
    </div>""", unsafe_allow_html=True)

st.markdown("---")

# ─── WEATHER PANEL ────────────────────────────────────────────────────────────

if "Weather" in selected_tab:
    st.markdown('<div class="panel-header">🌤 Weather Intelligence</div>', unsafe_allow_html=True)

    df = pg_query(f"""
        SELECT city, timestamp, temperature, humidity, wind_speed, weather_main, feels_like, comfort_level
        FROM weather_raw
        WHERE timestamp > NOW() - INTERVAL '{WINDOW}'
        ORDER BY timestamp DESC
    """)

    if not df.empty:
        c1, c2 = st.columns([2, 1])
        with c1:
            fig = px.line(df, x="timestamp", y="temperature", color="city",
                          title="Temperature Trend by City (°C)",
                          template="plotly_dark",
                          labels={"temperature": "°C", "timestamp": ""})
            fig.update_layout(paper_bgcolor=COLORS["card"], plot_bgcolor=COLORS["bg"])
            st.plotly_chart(fig, use_container_width=True)

        with c2:
            latest = df.groupby("city").first().reset_index()
            fig2 = go.Figure(go.Bar(
                x=latest["city"], y=latest["temperature"],
                marker_color=px.colors.sequential.Blues_r[:len(latest)],
                text=latest["temperature"].round(1),
                textposition="outside"
            ))
            fig2.update_layout(title="Latest Temperatures", template="plotly_dark",
                               paper_bgcolor=COLORS["card"], plot_bgcolor=COLORS["bg"])
            st.plotly_chart(fig2, use_container_width=True)

        # Scatter: humidity vs temp
        fig3 = px.scatter(df, x="humidity", y="temperature", color="city",
                          size="wind_speed", hover_data=["weather_main"],
                          title="Humidity vs Temperature (bubble = wind speed)",
                          template="plotly_dark")
        fig3.update_layout(paper_bgcolor=COLORS["card"], plot_bgcolor=COLORS["bg"])
        st.plotly_chart(fig3, use_container_width=True)

        # Comfort level donut
        comfort = df["comfort_level"].value_counts().reset_index()
        fig4 = px.pie(comfort, names="comfort_level", values="count",
                      title="Comfort Level Distribution", hole=0.5, template="plotly_dark")
        fig4.update_layout(paper_bgcolor=COLORS["card"])
        st.plotly_chart(fig4, use_container_width=True)

# ─── STOCKS PANEL ─────────────────────────────────────────────────────────────

elif "Stocks" in selected_tab:
    st.markdown('<div class="panel-header">📈 Market Intelligence</div>', unsafe_allow_html=True)

    df = pg_query(f"""
        SELECT symbol, timestamp, price, change_pct, volume, sector, sentiment, high, low
        FROM stock_ticks
        WHERE timestamp > NOW() - INTERVAL '{WINDOW}'
        ORDER BY timestamp DESC
    """)

    if not df.empty:
        latest = df.groupby("symbol").first().reset_index()

        c1, c2 = st.columns(2)
        with c1:
            colors = [COLORS["green"] if v >= 0 else COLORS["red"] for v in latest["change_pct"]]
            fig = go.Figure(go.Bar(
                x=latest["symbol"], y=latest["change_pct"],
                marker_color=colors,
                text=latest["change_pct"].apply(lambda x: f"{x:+.2f}%"),
                textposition="outside"
            ))
            fig.update_layout(title="Latest % Change by Symbol",
                              template="plotly_dark",
                              paper_bgcolor=COLORS["card"], plot_bgcolor=COLORS["bg"])
            st.plotly_chart(fig, use_container_width=True)

        with c2:
            sector_vol = df.groupby("sector")["volume"].sum().reset_index()
            fig2 = px.pie(sector_vol, names="sector", values="volume",
                          title="Volume by Sector", hole=0.4, template="plotly_dark")
            fig2.update_layout(paper_bgcolor=COLORS["card"])
            st.plotly_chart(fig2, use_container_width=True)

        # OHLC candlestick for selected symbol
        sym = st.selectbox("Select Symbol", sorted(df["symbol"].unique()))
        sym_df = df[df["symbol"] == sym].sort_values("timestamp")

        if len(sym_df) > 1:
            fig3 = go.Figure(go.Candlestick(
                x=sym_df["timestamp"],
                open=sym_df["price"] * 0.999,   # Approximate for tick data
                high=sym_df["high"],
                low=sym_df["low"],
                close=sym_df["price"],
                name=sym
            ))
            fig3.update_layout(title=f"{sym} Price Action",
                               template="plotly_dark",
                               paper_bgcolor=COLORS["card"], plot_bgcolor=COLORS["bg"],
                               xaxis_rangeslider_visible=False)
            st.plotly_chart(fig3, use_container_width=True)

        # Sentiment distribution
        sent = df["sentiment"].value_counts().reset_index()
        fig4 = px.bar(sent, x="sentiment", y="count",
                      color="sentiment",
                      color_discrete_map={"bullish": COLORS["green"], "bearish": COLORS["red"]},
                      title="Sentiment Distribution", template="plotly_dark")
        fig4.update_layout(paper_bgcolor=COLORS["card"], plot_bgcolor=COLORS["bg"])
        st.plotly_chart(fig4, use_container_width=True)

# ─── TRAFFIC PANEL ────────────────────────────────────────────────────────────

elif "Traffic" in selected_tab:
    st.markdown('<div class="panel-header">🚦 Traffic Intelligence</div>', unsafe_allow_html=True)

    df = pg_query(f"""
        SELECT zone, timestamp, congestion_level, jam_factor, speed_kph,
               delay_secs, incident_type, is_rush_hour
        FROM traffic_events
        WHERE timestamp > NOW() - INTERVAL '{WINDOW}'
        ORDER BY timestamp DESC
    """)

    if not df.empty:
        # Jam factor heatmap by zone and hour
        df["hour"] = pd.to_datetime(df["timestamp"]).dt.hour
        pivot = df.pivot_table(values="jam_factor", index="zone", columns="hour", aggfunc="mean")
        fig = go.Figure(go.Heatmap(
            z=pivot.values, x=pivot.columns, y=pivot.index,
            colorscale=[[0, "#3FB950"], [0.5, "#D29922"], [1, "#F85149"]],
            colorbar=dict(title="Jam Factor")
        ))
        fig.update_layout(title="Jam Factor Heatmap (Zone × Hour)",
                          template="plotly_dark",
                          paper_bgcolor=COLORS["card"], plot_bgcolor=COLORS["bg"])
        st.plotly_chart(fig, use_container_width=True)

        c1, c2 = st.columns(2)
        with c1:
            zone_avg = df.groupby("zone")["jam_factor"].mean().sort_values(ascending=False).reset_index()
            color = [COLORS["red"] if v > 6 else COLORS["yellow"] if v > 3 else COLORS["green"]
                     for v in zone_avg["jam_factor"]]
            fig2 = go.Figure(go.Bar(x=zone_avg["zone"], y=zone_avg["jam_factor"],
                                    marker_color=color, text=zone_avg["jam_factor"].round(1),
                                    textposition="outside"))
            fig2.update_layout(title="Avg Jam Factor by Zone", template="plotly_dark",
                               paper_bgcolor=COLORS["card"], plot_bgcolor=COLORS["bg"])
            st.plotly_chart(fig2, use_container_width=True)

        with c2:
            inc_types = df["incident_type"].value_counts().reset_index()
            fig3 = px.pie(inc_types, names="incident_type", values="count",
                          title="Incident Types", hole=0.4, template="plotly_dark")
            fig3.update_layout(paper_bgcolor=COLORS["card"])
            st.plotly_chart(fig3, use_container_width=True)

# ─── SOCIAL PANEL ─────────────────────────────────────────────────────────────

elif "Social" in selected_tab:
    st.markdown('<div class="panel-header">💬 Social Media Intelligence</div>', unsafe_allow_html=True)

    df = pg_query(f"""
        SELECT tracked_term, platform, sentiment, sentiment_score, likes,
               reposts, reach, engagement_score, timestamp
        FROM social_posts
        WHERE timestamp > NOW() - INTERVAL '{WINDOW}'
        ORDER BY timestamp DESC
    """)

    if not df.empty:
        c1, c2, c3 = st.columns(3)
        with c1:
            avg_sent = round(df["sentiment_score"].mean(), 3)
            color = COLORS["green"] if avg_sent > 0.6 else COLORS["red"]
            st.markdown(f'<div class="metric-card"><div class="metric-value" style="color:{color}">{avg_sent}</div><div class="metric-label">Avg Sentiment Score</div></div>', unsafe_allow_html=True)
        with c2:
            st.markdown(f'<div class="metric-card"><div class="metric-value" style="color:{COLORS["accent"]}">{df["reach"].sum():,.0f}</div><div class="metric-label">Total Reach</div></div>', unsafe_allow_html=True)
        with c3:
            st.markdown(f'<div class="metric-card"><div class="metric-value" style="color:{COLORS["purple"]}">{len(df)}</div><div class="metric-label">Posts Analyzed</div></div>', unsafe_allow_html=True)

        st.markdown("")

        # Sentiment trend over time by term
        df["ts_trunc"] = pd.to_datetime(df["timestamp"]).dt.floor("5min")
        trend = df.groupby(["ts_trunc", "tracked_term"])["sentiment_score"].mean().reset_index()
        fig = px.line(trend, x="ts_trunc", y="sentiment_score", color="tracked_term",
                      title="Sentiment Score Trend by Tracked Term",
                      template="plotly_dark", labels={"ts_trunc": "", "sentiment_score": "Sentiment"})
        fig.update_layout(paper_bgcolor=COLORS["card"], plot_bgcolor=COLORS["bg"])
        st.plotly_chart(fig, use_container_width=True)

        c1, c2 = st.columns(2)
        with c1:
            plat = df.groupby("platform")[["likes", "reposts", "reach"]].sum().reset_index()
            fig2 = px.bar(plat, x="platform", y=["likes", "reposts"],
                          barmode="group", title="Engagement by Platform",
                          template="plotly_dark")
            fig2.update_layout(paper_bgcolor=COLORS["card"], plot_bgcolor=COLORS["bg"])
            st.plotly_chart(fig2, use_container_width=True)
        with c2:
            sent_dist = df.groupby(["tracked_term", "sentiment"]).size().reset_index(name="count")
            fig3 = px.bar(sent_dist, x="tracked_term", y="count", color="sentiment",
                          title="Sentiment Mix by Term",
                          color_discrete_map={"positive": COLORS["green"],
                                              "negative": COLORS["red"],
                                              "neutral": COLORS["yellow"]},
                          template="plotly_dark")
            fig3.update_layout(paper_bgcolor=COLORS["card"], plot_bgcolor=COLORS["bg"])
            st.plotly_chart(fig3, use_container_width=True)

# ─── IOT PANEL ────────────────────────────────────────────────────────────────

elif "IoT" in selected_tab:
    st.markdown('<div class="panel-header">🔌 IoT Sensor Intelligence</div>', unsafe_allow_html=True)

    df = pg_query(f"""
        SELECT sensor_id, sensor_type, location, value, unit,
               is_anomaly, anomaly_score, timestamp
        FROM iot_readings
        WHERE timestamp > NOW() - INTERVAL '{WINDOW}'
        ORDER BY timestamp DESC
    """)

    if not df.empty:
        anomalies = df[df["is_anomaly"]]
        normal    = df[~df["is_anomaly"]]

        c1, c2, c3 = st.columns(3)
        with c1:
            rate = round(len(anomalies) / len(df) * 100, 2) if len(df) else 0
            color = COLORS["red"] if rate > 5 else COLORS["yellow"] if rate > 2 else COLORS["green"]
            st.markdown(f'<div class="metric-card"><div class="metric-value" style="color:{color}">{rate}%</div><div class="metric-label">Anomaly Rate</div></div>', unsafe_allow_html=True)
        with c2:
            st.markdown(f'<div class="metric-card"><div class="metric-value" style="color:{COLORS["red"]}">{len(anomalies)}</div><div class="metric-label">Anomalies Detected</div></div>', unsafe_allow_html=True)
        with c3:
            st.markdown(f'<div class="metric-card"><div class="metric-value" style="color:{COLORS["accent"]}">{df["sensor_id"].nunique()}</div><div class="metric-label">Active Sensors</div></div>', unsafe_allow_html=True)

        st.markdown("")

        # Scatter: normal vs anomaly
        fig = go.Figure()
        fig.add_trace(go.Scatter(
            x=normal["timestamp"], y=normal["value"],
            mode="markers", name="Normal",
            marker=dict(color=COLORS["green"], size=4, opacity=0.5)
        ))
        fig.add_trace(go.Scatter(
            x=anomalies["timestamp"], y=anomalies["value"],
            mode="markers", name="Anomaly",
            marker=dict(color=COLORS["red"], size=10, symbol="x")
        ))
        fig.update_layout(title="Sensor Readings: Normal vs Anomaly",
                          template="plotly_dark",
                          paper_bgcolor=COLORS["card"], plot_bgcolor=COLORS["bg"])
        st.plotly_chart(fig, use_container_width=True)

        # Anomaly heatmap: sensor_type × location
        anom_heat = df.groupby(["sensor_type", "location"])["is_anomaly"].mean().reset_index()
        anom_pivot = anom_heat.pivot(index="sensor_type", columns="location", values="is_anomaly")
        fig2 = go.Figure(go.Heatmap(
            z=anom_pivot.values, x=anom_pivot.columns, y=anom_pivot.index,
            colorscale=[[0, COLORS["green"]], [1, COLORS["red"]]],
            text=[[f"{v:.1%}" for v in row] for row in anom_pivot.values],
            texttemplate="%{text}"
        ))
        fig2.update_layout(title="Anomaly Rate: Type × Location",
                           template="plotly_dark",
                           paper_bgcolor=COLORS["card"], plot_bgcolor=COLORS["bg"])
        st.plotly_chart(fig2, use_container_width=True)

        # Top anomalous sensors
        top_anom = (anomalies.groupby("sensor_id")["anomaly_score"]
                    .mean().sort_values(ascending=False).head(10).reset_index())
        fig3 = go.Figure(go.Bar(x=top_anom["anomaly_score"], y=top_anom["sensor_id"],
                                orientation="h", marker_color=COLORS["red"]))
        fig3.update_layout(title="Top 10 Anomalous Sensors (avg score)",
                           template="plotly_dark",
                           paper_bgcolor=COLORS["card"], plot_bgcolor=COLORS["bg"])
        st.plotly_chart(fig3, use_container_width=True)

# ─── OVERVIEW PANEL ───────────────────────────────────────────────────────────

elif "Overview" in selected_tab:
    st.markdown('<div class="panel-header">📊 Pipeline Overview</div>', unsafe_allow_html=True)

    throughput_df = pg_query("""
        SELECT 'weather' AS source, COUNT(*) AS records FROM weather_raw WHERE ingested_at > NOW() - INTERVAL '1 hour'
        UNION ALL
        SELECT 'stocks',  COUNT(*) FROM stock_ticks     WHERE ingested_at > NOW() - INTERVAL '1 hour'
        UNION ALL
        SELECT 'traffic', COUNT(*) FROM traffic_events  WHERE ingested_at > NOW() - INTERVAL '1 hour'
        UNION ALL
        SELECT 'social',  COUNT(*) FROM social_posts    WHERE ingested_at > NOW() - INTERVAL '1 hour'
        UNION ALL
        SELECT 'iot',     COUNT(*) FROM iot_readings    WHERE ingested_at > NOW() - INTERVAL '1 hour'
    """)

    if not throughput_df.empty:
        colors = [COLORS["accent"], COLORS["green"], COLORS["yellow"],
                  COLORS["purple"], COLORS["orange"]]
        fig = go.Figure(go.Bar(
            x=throughput_df["source"], y=throughput_df["records"],
            marker_color=colors,
            text=throughput_df["records"],
            textposition="outside"
        ))
        fig.update_layout(title="Records Ingested (Last 1 Hour) by Source",
                          template="plotly_dark",
                          paper_bgcolor=COLORS["card"], plot_bgcolor=COLORS["bg"])
        st.plotly_chart(fig, use_container_width=True)

# ─── Auto Refresh ─────────────────────────────────────────────────────────────

if auto_refresh:
    time.sleep(refresh_rate)
    st.rerun()
