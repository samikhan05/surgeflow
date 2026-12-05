#!/bin/bash
# Creates the Kafka topics used by SurgeFlow

TOPICS="ride-requests driver-locations surge-prices"

for TOPIC in $TOPICS; do
    ~/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
        --create --if-not-exists --topic $TOPIC \
        --partitions 3 --replication-factor 1
done

echo "Current topics:"
~/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list