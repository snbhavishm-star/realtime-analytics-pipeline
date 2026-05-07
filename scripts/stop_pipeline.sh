#!/bin/bash
# scripts/stop_pipeline.sh
set -e
echo "🛑 Stopping Real-Time Analytics Pipeline..."
cd docker
docker compose down --remove-orphans
echo "✅  All services stopped."
