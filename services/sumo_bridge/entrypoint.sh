#!/usr/bin/env bash
set -e

SCENARIO="${SCENARIO:-S1}"
RANDOM_SEED="${RANDOM_SEED:-42}"

echo "[INIT] SUMO Bridge baslatiliyor | Senaryo: ${SCENARIO} | Mod: ${CONTROL_MODE:-adaptive} | Seed: ${RANDOM_SEED}"

python3 /app/sumo_net/build_network.py

echo "[INIT] Trafik senaryo dosyalari uretiliyor (${SCENARIO}, seed=${RANDOM_SEED})..."
python3 /app/sumo_net/generate_scenarios.py --scenario "${SCENARIO}" --seed "${RANDOM_SEED}"

exec python3 /app/services/sumo_bridge/bridge.py
