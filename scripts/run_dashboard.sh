#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"

source "$PROJECT_DIR/.venv/bin/activate"
cd "$PROJECT_DIR"

if [[ ! -d dashboard/dist ]]; then
  (cd dashboard && npm install && npm run build)
fi

export RAY_HEAD_IP="${RAY_HEAD_IP:-10.20.123.149}"
export RAY_WORKER_IP="${RAY_WORKER_IP:-10.20.143.169}"
python dashboard_server.py --host 127.0.0.1 --port 8088

