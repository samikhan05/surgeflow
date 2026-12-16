#!/bin/bash
# SurgeFlow environment settings (cross-platform: macOS Homebrew & Ubuntu Linux)
#   source scripts/env.sh

if [ -z "$JAVA_HOME" ]; then
    if [ -d "/opt/homebrew/opt/openjdk@11/libexec/openjdk.jdk/Contents/Home" ]; then
        export JAVA_HOME="/opt/homebrew/opt/openjdk@11/libexec/openjdk.jdk/Contents/Home"
    elif [ -d "/usr/lib/jvm/java-11-openjdk-amd64" ]; then
        export JAVA_HOME="/usr/lib/jvm/java-11-openjdk-amd64"
    elif command -v /usr/libexec/java_home >/dev/null 2>&1; then
        export JAVA_HOME="$(/usr/libexec/java_home -v 11 2>/dev/null || true)"
    fi
fi

if [ -n "$JAVA_HOME" ]; then
    export PATH="$JAVA_HOME/bin:$PATH"
fi

export KAFKA_HOME="${KAFKA_HOME:-$HOME/kafka}"
export PROJECT_HOME="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
if [ -f "$HOME/pyspark-env/bin/activate" ]; then
    # shellcheck disable=SC1091
    source "$HOME/pyspark-env/bin/activate"
fi
export PYTHONUNBUFFERED=1

echo "SurgeFlow env loaded (JAVA_HOME=${JAVA_HOME:-unset})"
