#!/bin/bash
# Creates the Kafka topics used by SurgeFlow
#   ./scripts/create_topics.sh          -> live topics (ride-requests, ...)
#   ./scripts/create_topics.sh test-    -> separate topics for the automated tests (test-ride-requests, ...)

PREFIX=${1:-}
TOPICS="ride-requests driver-locations surge-prices surge-forecast"

for TOPIC in $TOPICS; do
    ~/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
        --create --if-not-exists --topic "${PREFIX}${TOPIC}" \
        --partitions 3 --replication-factor 1
done

echo "Current topics:"
~/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list
