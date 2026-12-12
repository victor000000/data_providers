import pytest

from data_providers import accounts


def test_environment_overrides_config(monkeypatch, tmp_path):
    config = tmp_path / "config.toml"
    config.write_text('[accounts]\nibkr = "UFROMCONFIG"\n')
    monkeypatch.setenv("DATA_PROVIDERS_CONFIG", str(config))
    monkeypatch.delenv("DATA_PROVIDERS_ACCOUNT_IBKR", raising=False)
    assert accounts.account("ibkr") == "UFROMCONFIG"
    monkeypatch.setenv("DATA_PROVIDERS_ACCOUNT_IBKR", "UFROMENV")
    assert accounts.account("ibkr") == "UFROMENV"


def test_missing_account_raises_instead_of_defaulting(monkeypatch, tmp_path):
    monkeypatch.setenv("DATA_PROVIDERS_CONFIG", str(tmp_path / "absent.toml"))
    monkeypatch.delenv("DATA_PROVIDERS_ACCOUNT_SCHWAB", raising=False)
    with pytest.raises(LookupError, match="schwab"):
        accounts.account("schwab")


def test_unknown_name_is_rejected():
    with pytest.raises(ValueError):
        accounts.account("futu")


def test_suite_uses_placeholder_accounts():
    from data_providers.jobs.trades.fetch_tws_ibkr import ACCOUNT
    from data_providers.jobs.trades.load_schwab_csv import ACCOUNT as SCHWAB
    assert (ACCOUNT, SCHWAB) == ("U0000000", "12345678SCHW")
