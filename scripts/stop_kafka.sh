#!/bin/bash
# Stops Kafka and waits until the port is closed

port_open() { (exec 3<>/dev/tcp/localhost/9092) 2>/dev/null; }

~/kafka/bin/kafka-server-stop.sh
for i in $(seq 1 30); do
    port_open || break
    sleep 1
done
echo "Kafka stopped."
