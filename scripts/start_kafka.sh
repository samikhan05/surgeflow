#!/bin/bash
# Starts Kafka in the background

if pgrep -f kafka.Kafka > /dev/null; then
    echo "Kafka is already running."
    exit 0
fi

~/kafka/bin/kafka-server-start.sh -daemon ~/kafka/config/kraft/server.properties
echo "Starting Kafka..."
sleep 8

if pgrep -f kafka.Kafka > /dev/null; then
    echo "✅ Kafka is running on localhost:9092"
else
    echo "❌ Kafka failed to start. Check: ~/kafka/logs/server.log"
fi