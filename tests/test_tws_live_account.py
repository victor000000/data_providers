from types import SimpleNamespace as NS
import pytest
from data_providers.jobs.trades.fetch_tws_ibkr import ACCOUNT, fetch_account_data


def test_paper_connection_rejected_before_execution_or_position_requests():
    ib = NS(managedAccounts=lambda: ['DUR300593'])
    with pytest.raises(RuntimeError, match='live IBKR account is unavailable'):
        fetch_account_data(ib)


def test_shared_connection_only_returns_configured_account():
    live_fill = NS(execution=NS(acctNumber=ACCOUNT))
    paper_fill = NS(execution=NS(acctNumber='DUR300593'))
    live_position = NS(account=ACCOUNT)
    paper_position = NS(account='DUR300593')
    def executions(query):
        assert query.acctCode == ACCOUNT
        return [live_fill, paper_fill]
    ib = NS(managedAccounts=lambda: [ACCOUNT, 'DUR300593'], reqExecutions=executions,
            reqPositions=lambda: [live_position, paper_position])
    assert fetch_account_data(ib) == ([live_fill], [live_position])


def test_cash_and_options_share_one_immutable_gateway_snapshot(tmp_path):
    from datetime import date, datetime
    import json
    import duckdb
    from data_providers.jobs.trades.broker_receipts import store_ibkr_snapshot

    stamp = datetime(2026, 12, 5, 8)
    path = tmp_path / 'ibkr.json'
    path.write_text(json.dumps({'positions': [{'secType': 'CASH'}, {'secType': 'OPT'}]}))
    cash = [stamp, 'test', 'EUR', 'CASH', 'EUR.USD', None, None, None, 'USD', 10]
    option = [stamp, 'test', 'A', 'OPT', 'A261218C100', date(2026, 12, 18), 100., 'C', 'USD', 2]
    with duckdb.connect() as con:
        for _ in range(2):
            assert store_ibkr_snapshot(con, path, stamp, 'test', [cash, option]) == [option]
        assert con.execute('SELECT raw_content FROM broker_snapshot_receipts').fetchall() == [(path.read_bytes(),)]
        assert con.execute('SELECT symbol, qty FROM broker_snapshot_positions').fetchall() == [(option[4], 2.)]
