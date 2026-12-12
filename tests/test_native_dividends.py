"""Native amount basis, scope integrity and revision preservation."""
from copy import deepcopy
from datetime import datetime,UTC
import json
import duckdb
import pytest
from data_providers.providers.native_dividends import SOURCE,validate,normalize
from data_providers.data.schema.dividends import ensure


ITEM=dict(native_ticker='NVDA',params={'ex_dividend_date.gte':'2024-11-07','ex_dividend_date.lte':'2026-11-06'})
ROW=dict(id='event',ticker='NVDA',ex_dividend_date='2025-03-05',cash_amount=0.04,
         split_adjusted_cash_amount=0.004,currency='USD',frequency=4,
         declaration_date='2025-02-19',record_date='2025-03-06',pay_date='2025-03-27')


def test_native_amount_bases_and_receipt_revisions_remain_separate():
    document={'status':'OK','results':[ROW]}
    row,=validate(document,ITEM)
    received=datetime(2026,11,7,tzinfo=UTC)
    values=normalize(row,canonical='NVDA',receipt_id='receipt',raw_sha256='a'*64,retrieved_at=received)
    with duckdb.connect() as c:
        ensure(c)
        c.execute('INSERT INTO dividend_observations VALUES ('+','.join('?' for _ in values)+')',values)
        later=normalize(row,canonical='NVDA',receipt_id='new_receipt',raw_sha256='b'*64,retrieved_at=received)
        c.execute('INSERT INTO dividend_observations VALUES ('+','.join('?' for _ in later)+')',later)
        records=c.execute('SELECT source,cash_amount,split_adjusted_cash_amount,currency,source_event_time,available_at,native_details FROM dividend_observations').fetchall()
        assert len(records)==2 and all(r[:6]==(SOURCE,0.04,0.004,'USD',None,None) for r in records)
        assert all(json.loads(r[6])==ROW for r in records)


def test_missing_adjusted_amount_and_currency_remain_null():
    row=dict(ticker='NVDA',ex_dividend_date='2025-03-05',cash_amount=0.04)
    assert validate({'status':'OK','results':[row]},ITEM)==[row]
    values=normalize(row,canonical='NVDA',receipt_id='receipt',raw_sha256='a'*64,
                     retrieved_at=datetime.now(UTC))
    assert values[2] is None and values[10:12]==(None,None)
    assert values[15:17]==(None,None)
    assert validate({'status':'OK','results':[]},ITEM)==[]


@pytest.mark.parametrize('change',[
    dict(ticker='OTHER'),dict(ex_dividend_date='2024-11-06'),
    dict(cash_amount=float('nan')),dict(split_adjusted_cash_amount=float('inf')),
    dict(cash_amount=True),dict(currency='unknown'),dict(frequency=-1),
    dict(frequency=True),dict(record_date='bad'),dict(id=''),
])
def test_bad_native_scope_or_values_hold(change):
    row=deepcopy(ROW);row.update(change)
    with pytest.raises((ValueError,TypeError)):
        validate({'status':'OK','results':[row]},ITEM)


def test_pagination_denial_and_duplicate_hold():
    for document in [dict(status='NOT_AUTHORIZED',results=[]),
                     dict(status='OK',results=[ROW],next_url='next'),
                     dict(status='OK',results=[ROW,ROW])]:
        with pytest.raises(ValueError):validate(document,ITEM)
