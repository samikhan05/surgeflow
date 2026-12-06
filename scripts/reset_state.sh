#!/bin/bash
# Deletes the engine's streaming state and outputs (needed after changing window settings,
# after updating the engine code, or after a bad crash). Kafka data is NOT touched.
cd "$(dirname "$0")/.." || exit 1
rm -rf checkpoints output
echo "✅ checkpoints/ and output/ removed - the engine starts fresh next time."
