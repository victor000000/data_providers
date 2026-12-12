"""Broker account identifiers come from local configuration, never from source code.

Set them in the git-ignored ``config.local.toml``::

    [accounts]
    ibkr = "<IBKR account>"
    schwab = "<Schwab account as exported, e.g. 12345678SCHW>"
    cn_futures = "<mainland futures account>"

or per account with ``DATA_PROVIDERS_ACCOUNT_<NAME>`` (for example
``DATA_PROVIDERS_ACCOUNT_IBKR``). A missing identifier raises instead of defaulting, so
trading loaders can never write fills or balances under an empty or wrong account.
"""
import os
import tomllib
from pathlib import Path

NAMES = ("ibkr", "schwab", "cn_futures")


def _config_path():
    return Path(os.environ.get(
        "DATA_PROVIDERS_CONFIG", Path(__file__).resolve().parents[1] / "config.local.toml"
    )).expanduser()


def account(name):
    """Return the configured identifier for ``name`` (one of ``NAMES``)."""
    if name not in NAMES:
        raise ValueError(f"Unknown account name {name!r}; expected one of {NAMES}")
    value = os.environ.get(f"DATA_PROVIDERS_ACCOUNT_{name.upper()}")
    if value:
        return value
    config = _config_path()
    if config.is_file():
        with config.open("rb") as handle:
            value = tomllib.load(handle).get("accounts", {}).get(name)
        if value:
            return str(value)
    raise LookupError(f"Account {name!r} is not configured: set [accounts].{name} in {config} "
                      f"or DATA_PROVIDERS_ACCOUNT_{name.upper()}")
