"""The standalone suite never reads credentials or databases from a live runtime."""
import atexit
import os
from pathlib import Path
import shutil
import tempfile

_runtime = tempfile.TemporaryDirectory(prefix="data-providers-tests-")
atexit.register(_runtime.cleanup)
os.environ["DATA_PROVIDERS_HOME"] = _runtime.name
# Never read the host's config.local.toml (accounts, paths, storage roots).
os.environ["DATA_PROVIDERS_CONFIG"] = str(Path(_runtime.name) / "absent-config.toml")
# Placeholder broker accounts: the suite never sees the real identifiers in local config.
for _name, _value in (("IBKR", "U0000000"), ("SCHWAB", "12345678SCHW"), ("CN_FUTURES", "00000000")):
    os.environ[f"DATA_PROVIDERS_ACCOUNT_{_name}"] = _value
seed = Path(__file__).resolve().parents[1] / "data_providers/seed"
plans = Path(_runtime.name) / "plans"
plans.mkdir()
for path in seed.glob("*.csv"):
    shutil.copy2(path, plans / path.name)
