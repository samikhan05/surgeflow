#!/bin/bash
# Generates simulated price history (if missing) and trains the surge forecast model.
#   ./scripts/train_model.sh                 # normal
#   ./scripts/train_model.sh --regenerate    # fresh simulation data first
cd "$(dirname "$0")/.." || exit 1
source scripts/env.sh
python ml/train.py "$@"
