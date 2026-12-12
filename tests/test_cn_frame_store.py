import datetime as dt
import sys
from types import SimpleNamespace

import duckdb
import pandas as pd
import pytest

from data_providers.data.schema import cn, history
from data_providers.jobs.data_ops import fetch_cn_products
from data_providers.jobs.data_ops.download_cn_option_bars import write_frames


def setup_store(expiry=dt.date(2026, 12, 11)):
    con = duckdb.connect()
    cn.init(con)
    con.execute("""INSERT INTO option_bars
        (source,contract,day,expiry,iv,close,venue,product) VALUES
        ('akshare_czce_ma','MA701C2500','2026-10-16',?,0.3,11,'CZCE','MA')""", [expiry])
    return con


def publish(con, oi):
    frame = pd.DataFrame([{'day': '2026-10-16', 'code': 'MA701C2500',
        'open': 10, 'high': 12, 'low': 9, 'close': 11, 'volume': 3, 'oi': oi}])
    return write_frames(con, frame, 'akshare_czce_ma', 'MA', 'day', 'code',
        'open', 'high', 'low', 'close', 'volume', 'oi', venue='CZCE')


@pytest.mark.parametrize("expiry", [None, dt.date(2026, 12, 10)])
def test_czce_annual_frame_preserves_existing_expiry_and_iv(expiry):
    con = setup_store(expiry)
    for _ in range(2):
        assert publish(con, 7) == (1, 1)
    assert con.execute('select count(*),max(expiry),max(iv),max(oi) from option_bars').fetchone() == (
        1, expiry, 0.3, 7)
    assert con.execute('select count(*),max(call_oi),max(call_vol) from option_flow_daily').fetchone() == (1, 7, 3)
    con.close()


def test_flow_failure_rolls_back_bar_enrichment():
    con = setup_store(dt.date(2026, 12, 31))
    con.execute('DROP TABLE option_flow_daily')
    con.execute(history.DDL[1].format(p='').replace('call_oi DOUBLE,', 'call_oi DOUBLE CHECK(call_oi>=0),'))
    with pytest.raises(duckdb.ConstraintException):
        publish(con, -7)
    assert con.execute('select expiry,oi from option_bars').fetchone() == (dt.date(2026, 12, 31), None)
    assert con.execute('select count(*) from option_flow_daily').fetchone()[0] == 0
    con.close()


@pytest.mark.parametrize("native_close, expected_close", [("0.00", 0), ("", None)])
def test_czce_settlement_is_preserved_separately_from_traded_close(native_close, expected_close):
    with duckdb.connect() as con:
        cn.init(con)
        frame = pd.DataFrame([{
            "day": "2026-10-16", "code": "MA701C2500",
            "open": "0.00", "high": "0.00", "low": "0.00", "close": native_close,
            "volume": "0", "oi": "7", "今结算": "18.50",
        }])
        assert write_frames(con, frame, "akshare_czce_ma", "MA", "day", "code",
            "open", "high", "low", "close", "volume", "oi", venue="CZCE") == (1, 1)
        assert con.execute("SELECT close, settle, volume, oi, expiry FROM option_bars").fetchone() == (
            expected_close, 18.5, 0, 7, None)


def test_czce_product_fetch_does_not_set_expiry_from_annual_contract_code(tmp_path, monkeypatch):
    path = tmp_path / "cn_market.duckdb"
    with duckdb.connect(str(path)) as con:
        cn.init(con)
    frame = pd.DataFrame([{
        "交易日期": "2026-10-16", "合约代码": "MA701C2500",
        "今开盘": "10", "今收盘": "11", "成交量(手)": "3", "今结算": "12",
    }])
    akshare = SimpleNamespace(
        tool_trade_date_hist_sina=lambda: {"trade_date": []},
        option_hist_yearly_czce=lambda *, symbol: frame,
    )
    monkeypatch.setitem(sys.modules, "akshare", akshare)
    monkeypatch.setattr(sys, "argv", ["fetch_cn_products", "--venues", "CZCE", "--products", "MA"])
    monkeypatch.setattr(fetch_cn_products, "CN", path)
    monkeypatch.setattr(fetch_cn_products.time, "sleep", lambda _: None)
    fetch_cn_products.main()
    with duckdb.connect(str(path), read_only=True) as con:
        assert con.execute("SELECT contract, expiry, close, settle FROM option_bars").fetchall() == [
            ("MA701C2500", None, 11, 12)
        ]
