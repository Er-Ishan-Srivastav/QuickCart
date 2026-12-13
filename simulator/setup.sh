#!/usr/bin/env bash
# One-command local setup for Siddhi's QuickCart simulator.
# Run from anywhere inside the cloned repository:
#   bash simulator/setup.sh

set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

echo "[1/4] Checking Python..."
if ! command -v python >/dev/null 2>&1; then
  echo "ERROR: Python command not found. Install Python 3.10+ and reopen Git Bash."
  exit 1
fi
python --version

echo "[2/4] Creating project virtual environment..."
if [ ! -d ".venv" ]; then
  python -m venv .venv
fi

if [ -x ".venv/Scripts/python.exe" ]; then
  PYTHON=".venv/Scripts/python.exe"
elif [ -x ".venv/bin/python" ]; then
  PYTHON=".venv/bin/python"
else
  echo "ERROR: Could not find Python inside .venv. Remove only the broken .venv folder and rerun."
  exit 1
fi

echo "[3/4] Installing simulator dependencies..."
"$PYTHON" -m pip install --upgrade pip
"$PYTHON" -m pip install -r simulator/requirements.txt
"$PYTHON" -m pip install -e ./simulator

echo "[4/4] Verifying Kafka client and dataset..."
"$PYTHON" -c "import sys; from kafka import KafkaProducer; print('Python:', sys.executable); print('Kafka import: SUCCESS')"

DATA_DIR="data/raw/dark_store_custom_dataset"
if [ -d "$DATA_DIR" ]; then
  "$PYTHON" -c "from quickcart_simulator.data import load_reference_data; d=load_reference_data('$DATA_DIR'); print('Stores:', len(d.stores)); print('SKUs:', len(d.sku_prices)); print('Active assortment pairs:', sum(len(v) for v in d.assortment.values()))"
else
  echo "NOTE: Dataset folder not found at $DATA_DIR. Extract the source ZIP before running the simulator."
fi

echo
echo "Setup complete. Start the simulator only after Kafka is running:"
echo "  .venv/Scripts/python.exe -m quickcart_simulator.run --data-dir data/raw/dark_store_custom_dataset --brokers localhost:9092 --events-per-second 2 --duration-seconds 60 --verbose"
