#!/bin/bash
# Installs Apache Kafka 3.9.1 (KRaft mode, no Zookeeper) into ~/kafka
set -e

KAFKA_VERSION=3.9.1
SCALA_VERSION=2.13
KAFKA_NAME=kafka_${SCALA_VERSION}-${KAFKA_VERSION}

# 1. Download and unpack Kafka (skip if already there)
if [ -d "$HOME/kafka" ]; then
    echo "Kafka already installed at ~/kafka - skipping download."
else
    cd ~
    echo "Downloading Kafka ${KAFKA_VERSION}..."
    wget -q --show-progress https://archive.apache.org/dist/kafka/${KAFKA_VERSION}/${KAFKA_NAME}.tgz
    tar -xzf ${KAFKA_NAME}.tgz
    mv ${KAFKA_NAME} ~/kafka
    rm ${KAFKA_NAME}.tgz
fi

# 2. Keep Kafka data in ~/kafka-data (default /tmp is wiped on reboot)
mkdir -p ~/kafka-data
sed -i "s|^log.dirs=.*|log.dirs=$HOME/kafka-data|" ~/kafka/config/kraft/server.properties

# 3. Format storage (first time only)
if [ ! -f ~/kafka-data/meta.properties ]; then
    CLUSTER_ID=$(~/kafka/bin/kafka-storage.sh random-uuid)
    ~/kafka/bin/kafka-storage.sh format -t $CLUSTER_ID -c ~/kafka/config/kraft/server.properties
fi

echo "✅ Kafka installed at ~/kafka"