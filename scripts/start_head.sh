#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"
HEAD_IP="${1:-172.20.10.5}"

if [[ -f "$PROJECT_DIR/.venv/bin/activate" ]]; then
  source "$PROJECT_DIR/.venv/bin/activate"
elif [[ -f "$HOME/ray-test-venv/bin/activate" ]]; then
  source "$HOME/ray-test-venv/bin/activate"
else
  echo "No Ray virtual environment was found. Run scripts/setup_mac.sh first." >&2
  exit 1
fi

export RAY_ENABLE_WINDOWS_OR_OSX_CLUSTER=1
export RAY_DEFAULT_PYTHON_VERSION_MATCH_LEVEL=minor
cd "$PROJECT_DIR"

ray stop --force || true
ray start --head \
  --port=6379 \
  --node-ip-address="$HEAD_IP" \
  --node-manager-port=8076 \
  --object-manager-port=8077 \
  --runtime-env-agent-port=8078 \
  --dashboard-agent-grpc-port=8079 \
  --metrics-export-port=8080 \
  --min-worker-port=10002 \
  --max-worker-port=10101 \
  --include-dashboard=false \
  --disable-usage-stats

echo "HEAD READY at $HEAD_IP:6379"
