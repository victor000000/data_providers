#!/usr/bin/env bash
# Exercise the installed console entry point without the editable checkout.
set -euo pipefail
cd "$(dirname "$0")/.."
wheels=("$PWD"/dist/*.whl)
if [[ ${#wheels[@]} != 1 || ! -f ${wheels[0]} ]]; then
    echo "Expected exactly one wheel in dist/. Check for stale builds." >&2
    exit 1
fi
tmp=$(mktemp -d)
trap 'rm -rf -- "$tmp"' EXIT
uv export --locked --no-dev --no-emit-project --output-file "$tmp/core.txt" >/dev/null
uv venv --python .venv-native/bin/python "$tmp/env"
uv pip install --python "$tmp/env/bin/python" -r "$tmp/core.txt" "${wheels[0]}"
cd "$tmp"
unset PYTHONPATH
export DATA_PROVIDERS_HOME="$PWD/absent" DATA_PROVIDERS_CONFIG="$PWD/absent.toml"
env/bin/data-providers datasets >datasets.json
env/bin/python -I - <<'PY'
import json
from importlib.resources import files
from pathlib import Path

names = json.loads(Path("datasets.json").read_text())
assert "us_daily" in names and "broker_snapshot_receipts" not in names
assert files("data_providers.seed").joinpath("symbol_map.csv").is_file()
assert not Path("absent").exists(), "listing datasets created a runtime"
PY
