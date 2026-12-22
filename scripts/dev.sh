#!/bin/bash
# One-command launcher for the full SurgeFlow stack (Kafka, Spark, Simulator, ML, FastAPI, React)
set -e
cd "$(dirname "$0")/.."
source scripts/env.sh

./scripts/start_kafka.sh
./scripts/create_topics.sh

PIDS=()
cleanup() {
    echo ""
    echo "Stopping SurgeFlow services..."
    for pid in "${PIDS[@]}"; do
        kill "$pid" 2>/dev/null || true
    done
    wait 2>/dev/null || true
    echo "✅ All services stopped."
}
trap cleanup INT TERM EXIT

python streaming/surge_engine.py &
PIDS+=($!)

python simulator/city_simulator.py &
PIDS+=($!)

python ml/forecast_service.py &
PIDS+=($!)

python -m uvicorn api.server:app --host 127.0.0.1 --port 8000 &
PIDS+=($!)

(cd frontend && npm run dev -- --port 5173) &
PIDS+=($!)

echo ""
echo "🚀 SurgeFlow is running!"
echo "   Frontend : http://localhost:5173/city"
echo "   API      : http://127.0.0.1:8000/api/state"
echo "   Press Ctrl+C to stop all services."
wait
