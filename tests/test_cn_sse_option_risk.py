from datetime import date
from decimal import Decimal
import json

import duckdb
import pytest

from data_providers.data.schema import cn
from data_providers.providers.cn_sse_option_risk import JSON_QUERY, JSON_SOURCE, SOURCE, parse_export, parse_json_report


HEADER = "日期,合约编码,交易代码,合约简称,Delta,Theta,Gamma,Vega,Rho\n"
ROW = "2026-11-12\t, 10012637\t, 510050C2611A02650\t , 50ETF购\t , 1.000, -0.077, 0.000, 0.000, 0.094,\n"
DAY = date(2026, 11, 12)


def test_risk_export_keeps_adjusted_trading_code_and_reported_decimals():
    result = parse_export((HEADER + ROW).encode("utf-8-sig"), DAY, "r")
    assert result == [
        ("SSE", "510050", "10012637", "510050C2611A02650", "50ETF购", DAY, SOURCE,
         Decimal("1.000"), Decimal("-0.077"), Decimal("0.000"),
         Decimal("0.000"), Decimal("0.094"), "r", None, None),
    ]


@pytest.mark.parametrize("suffix", ["", ROW + ROW, ROW.replace("2026-11-12", "2026-11-13"),
                                    ROW.replace("0.094", "0.094000001"), ROW.replace("0.094", "NaN")])
def test_risk_export_rejects_unusable_native_rows(suffix):
    with pytest.raises(ValueError):
        parse_export((HEADER + suffix).encode(), DAY, "r")


def test_json_report_keeps_native_zero_iv():
    entry = dict(TRADE_DATE=str(DAY), SECURITY_ID="10012637", CONTRACT_ID="510050C2611M02650",
                 CONTRACT_SYMBOL="50ETF购", DELTA_VALUE="1.000", THETA_VALUE="-0.077",
                 GAMMA_VALUE="0.000", VEGA_VALUE="0.000", RHO_VALUE="0.094", IMPLC_VOLATLTY="0.000")
    raw = json.dumps(dict(sqlId=JSON_QUERY, result=[entry])).encode()
    row, = parse_json_report(raw, DAY, "r")
    assert row[6] == JSON_SOURCE and row[-2:] == (None, Decimal("0.000"))
    del entry["IMPLC_VOLATLTY"]
    with pytest.raises(ValueError, match="Missing native"):
        parse_json_report(json.dumps(dict(sqlId=JSON_QUERY, result=[entry])).encode(), DAY, "r")


def test_risk_schema_preserves_legacy_exchange_rows_and_accepts_unreported_vendor_rho():
    exchange_row, = parse_export((HEADER + ROW).encode(), DAY, "exchange-receipt")
    old_schema = cn.OPTION_RISK_DAILY_DDL.replace("rho DECIMAL(20,8),", "rho DECIMAL(20,8) NOT NULL,")
    insert = "INSERT INTO option_risk_daily VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)"
    vendor_row = (*exchange_row[:6], "vendor", *exchange_row[7:11], None,
                  "vendor-receipt", None, Decimal("0.25"))
    with duckdb.connect() as connection:
        connection.execute(old_schema)
        connection.execute(insert, exchange_row)
        cn.init(connection)
        cn.init(connection)
        connection.execute(insert, vendor_row)
        rows = connection.execute("SELECT * FROM option_risk_daily ORDER BY source").fetchall()
    assert rows == [exchange_row, vendor_row]
