#!/bin/bash
# Starts Kafka in the background and waits until it accepts connections on localhost:9092

port_open() { (exec 3<>/dev/tcp/localhost/9092) 2>/dev/null; }

if port_open; then
    echo "Kafka is already running."
    exit 0
fi

~/kafka/bin/kafka-server-start.sh -daemon ~/kafka/config/kraft/server.properties
echo -n "Starting Kafka"
for i in $(seq 1 30); do
    sleep 1
    echo -n "."
    if port_open; then
        echo ""
        echo "✅ Kafka is running on localhost:9092"
        exit 0
    fi
done
echo ""
echo "❌ Kafka failed to start. Check: ~/kafka/logs/server.log"
exit 1
