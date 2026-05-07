#!/bin/bash
# scripts/start_pipeline.sh
# ──────────────────────────────────────────────────────────────
# Starts the entire Real-Time Analytics Pipeline stack
# ──────────────────────────────────────────────────────────────

set -e

CYAN='\033[0;36m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
RED='\033[0;31m'
NC='\033[0m'

echo -e "${CYAN}"
echo "  ██████╗ ██╗██████╗ ███████╗██╗     ██╗███╗   ██╗███████╗"
echo "  ██╔══██╗██║██╔══██╗██╔════╝██║     ██║████╗  ██║██╔════╝"
echo "  ██████╔╝██║██████╔╝█████╗  ██║     ██║██╔██╗ ██║█████╗  "
echo "  ██╔═══╝ ██║██╔═══╝ ██╔══╝  ██║     ██║██║╚██╗██║██╔══╝  "
echo "  ██║     ██║██║     ███████╗███████╗██║██║ ╚████║███████╗"
echo "  ╚═╝     ╚═╝╚═╝     ╚══════╝╚══════╝╚═╝╚═╝  ╚═══╝╚══════╝"
echo -e "${NC}"
echo -e "${GREEN}  Real-Time Analytics Pipeline${NC}"
echo ""

# ── Validate env file ───────────────────────────────────────────────────────
if [ ! -f ".env" ]; then
    echo -e "${YELLOW}⚠  No .env file found. Copying from .env.example${NC}"
    cp .env.example .env
    echo -e "${RED}→  Please edit .env with your API keys before running in production!${NC}"
fi

# ── Step 1: Infrastructure ────────────────────────────────────────────────────
echo -e "${CYAN}[1/4] Starting infrastructure (Zookeeper, Kafka, PostgreSQL, MongoDB)...${NC}"
cd docker
docker compose up -d zookeeper kafka postgresql mongodb schema-registry
echo "Waiting 20s for brokers to become healthy..."
sleep 20

# ── Step 2: Create topics ────────────────────────────────────────────────────
echo -e "${CYAN}[2/4] Creating Kafka topics...${NC}"
docker compose up kafka-init
sleep 5

# ── Step 3: Start Spark ──────────────────────────────────────────────────────
echo -e "${CYAN}[3/4] Starting Spark cluster and submitting streaming job...${NC}"
docker compose up -d spark-master spark-worker
sleep 10
docker compose up -d spark-job

# ── Step 4: Start producers and dashboard ────────────────────────────────────
echo -e "${CYAN}[4/4] Starting data producers and Streamlit dashboard...${NC}"
docker compose up -d \
    producer-weather \
    producer-stocks \
    producer-traffic \
    producer-social \
    producer-iot \
    dashboard kafka-ui

echo ""
echo -e "${GREEN}✅  Pipeline is RUNNING!${NC}"
echo ""
echo -e "  📊  Streamlit Dashboard  → ${CYAN}http://localhost:8501${NC}"
echo -e "  🗂   Kafka UI             → ${CYAN}http://localhost:8080${NC}"
echo -e "  ⚡  Spark Master UI      → ${CYAN}http://localhost:9090${NC}"
echo -e "  🐘  PostgreSQL           → ${CYAN}localhost:5432${NC}"
echo -e "  🍃  MongoDB              → ${CYAN}localhost:27017${NC}"
echo ""
echo -e "  Run ${YELLOW}./scripts/stop_pipeline.sh${NC} to stop everything."
