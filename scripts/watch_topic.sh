#!/bin/bash
# Shows live messages from a Kafka topic.
# Usage:  ./scripts/watch_topic.sh ride-requests
#         ./scripts/watch_topic.sh driver-locations
#         ./scripts/watch_topic.sh surge-prices

TOPIC=${1:-ride-requests}
echo "Watching topic: $TOPIC   (Ctrl+C to stop)"
~/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic "$TOPIC"