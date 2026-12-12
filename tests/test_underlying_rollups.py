from datetime import UTC, datetime, timedelta

import duckdb

from data_providers import MarketData
from data_providers.data.schema.option_research import DDL


def test_rollup_uses_only_complete_source_specific_children(tmp_path):
    start = datetime(2026, 11, 13, 14, 30, tzinfo=UTC)
    step = timedelta(minutes=5)
    rows = []
    for index in range(6):
        stamp = start + index * step
        close = stamp + step
        price = float(10 + index)
        rows.append(('sip', 'SPY', stamp.date(), stamp, close, close, close,
                     price, price+1, price-1, price+0.5, 100, 2, 100*price,
                     price, False, True, 'raw', str(index), 1))
        if index != 1:
            rows.append(('other', 'SPY', stamp.date(), stamp, close, None, close,
                         price, price+1, price-1, price+0.5, 100, 2, None,
                         price, False, True, 'raw', 'other', 1))
    with duckdb.connect(str(tmp_path / 'market_history.duckdb')) as con:
        con.execute(DDL['underlying_bars_5m'])
        con.executemany('INSERT INTO underlying_bars_5m VALUES ('+','.join(['?']*20)+')', rows)

    md = MarketData(tmp_path, backend='duckdb')
    complete, = md.read('us_underlying_bars_30m', symbols=['SPY'], source='sip')
    assert complete['is_complete'] and complete['expected_5m_bars'] == 6
    assert (complete['open'], complete['high'], complete['low'], complete['close']) == (10, 16, 9, 15.5)
    assert (complete['volume'], complete['trade_count'], complete['vwap']) == (600, 12, 12.5)
    assert complete['available_at'] == start + 6 * step
    assert complete['child_receipt_ids'] == [str(i) for i in range(6)]
    tagged, = md.read_tagged('us_underlying_bars_30m', source='sip', columns=['close'])
    assert tagged['child_receipt_ids'] == complete['child_receipt_ids']

    incomplete, = md.read('us_underlying_bars_30m', symbols=['SPY'], source='other')
    assert incomplete['observed_5m_bars'] == 5 and not incomplete['is_complete']
    assert all(incomplete[field] is None for field in
               ['available_at', 'open', 'high', 'low', 'close', 'volume', 'trade_count', 'vwap'])
    first, second = md.read('us_underlying_bars_15m', symbols=['SPY'], source='other')
    assert not first['is_complete'] and second['is_complete']
    assert second['volume'] == 300 and second['vwap'] is None
