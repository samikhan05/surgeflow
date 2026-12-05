#!/bin/bash
# SurgeFlow environment settings - load this in every new terminal:
#   source scripts/env.sh

export JAVA_HOME=/usr/lib/jvm/java-11-openjdk-amd64   # Spark 3.5 needs Java 11
export PATH=$JAVA_HOME/bin:$PATH
export KAFKA_HOME=$HOME/kafka
export PROJECT_HOME=$HOME/surgeflow
source $HOME/pyspark-env/bin/activate
export PYTHONUNBUFFERED=1                              # print logs immediately (also when saved to a file)

echo "SurgeFlow env loaded (Java 11, pyspark-env active)"