#!/bin/bash
# Runs the SurgeFlow tests.
#   ./scripts/run_tests.sh                   # unit tests only (seconds, no Kafka needed): pricing + city/map/advice
#   ./scripts/run_tests.sh stability         # one experiment: stability | load | correctness | broker
#   ./scripts/run_tests.sh all               # unit tests + all experiments (~25 min, Kafka must run)
#   ./scripts/run_tests.sh all --quick       # shorter phases (~12 min)
# Experiments use their own Kafka topics (test-...), so stop the live simulator/engine first
# to keep the VM fast. The broker test stops and restarts Kafka itself.
cd "$(dirname "$0")/.." || exit 1
source scripts/env.sh
python tests/test_pricing.py || exit 1
python tests/test_city.py || exit 1
if [ -n "$1" ]; then
    python tests/experiments.py "$@"
fi
