#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
# User-authorized storage migration: prevent any new native maintenance work.
if [[ -f "$PWD/.local/storage-migration-20261108/HOLD.json" ]]; then
  echo "Data-provider tasks are paused for storage migration; see .local/storage-migration-20261108/RESUME.md. No command was executed." >&2
  exit 75
fi
# Once cut over, refuse accidental writes to an internal fallback directory.
if [ -f "$PWD/.local/provider-storage/enabled" ]; then
  "$PWD/scripts/provider-storage-guard.sh" || exit 75
fi
export DATA_PROVIDERS_HOME="${DATA_PROVIDERS_HOME:-$PWD/runtime}"
# TRADING_LOGS_DIR: an explicit override; otherwise [paths].trading_logs_dir in config.local.toml.
if [ -n "${TRADING_LOGS_DIR:-}" ]; then export TRADING_LOGS_DIR; fi
export IB_HOST="${IB_HOST:-127.0.0.1}"
export FUTU_HOST="${FUTU_HOST:-127.0.0.1}"
export TZ=UTC
export PATH="$PWD/.venv-native/bin:$PATH"
exec "$@"
