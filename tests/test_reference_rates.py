import duckdb
import pytest

from data_providers import MarketData, lake
from data_providers.data.schema.reference_rates import ensure
from data_providers.initialize import initialize


def test_native_rate_revisions_preserve_effective_date_units_and_unknown_clocks():
    with duckdb.connect() as con:
        ensure(con)
        values = ['nyfed', 'SOFR', 'USD', '2026-11-05', 3.92, 'percent_per_annum',
                  None, None, '2026-11-07 09:00:00+00', 'original',
                  'raw_checksum_verified', '{"percentRate":3.92}']
        con.execute('INSERT INTO reference_rate_observations VALUES (' + ','.join('?' for _ in values) + ')', values)
        revised = list(values)
        revised[4], revised[9] = 3.93, 'independent_revision'
        con.execute('INSERT INTO reference_rate_observations VALUES (' + ','.join('?' for _ in values) + ')', revised)
        assert con.execute('SELECT count(*),count(available_at),count(source_event_time) '
                           'FROM reference_rate_observations').fetchone() == (2, 0, 0)
        assert con.execute('SELECT min(effective_date)::VARCHAR,min(unit),min(rate_percent) '
                           'FROM reference_rate_observations').fetchone() == (
                               '2026-11-05', 'percent_per_annum', 3.92)


def test_cn_reference_rates_use_the_cn_store_in_both_backends(tmp_path):
    home = initialize(tmp_path)
    for filename in lake.STORES.values():
        path = home / filename
        if not path.exists():
            with duckdb.connect(str(path)):
                pass
    for store, currency, rate_id in [('cn_market.duckdb', 'CNY', 'CGB_3M'),
                                     ('market_history.duckdb', 'USD', 'SOFR')]:
        with duckdb.connect(str(home / store)) as con:
            ensure(con)
            con.execute('INSERT INTO reference_rate_observations VALUES '
                        "('source', ?, ?, '2026-11-05', 1.23, 'percent_per_annum', NULL, NULL, "
                        "'2026-11-07 09:00:00+00', 'receipt', 'raw_checksum_verified', '{}')",
                        [rate_id, currency])
    release = lake.publish(home)['release']
    for backend, pin in [('duckdb', None), ('parquet', release)]:
        client = MarketData(home, backend=backend, release=pin)
        assert [(row['currency'], row['rate_id']) for row in client.read('cn_reference_rates')] == [('CNY', 'CGB_3M')]
        assert [(row['currency'], row['rate_id']) for row in client.read('us_reference_rates')] == [('USD', 'SOFR')]


@pytest.mark.parametrize(('column', 'bad'), [('rate_percent', float('nan')),
                                          ('rate_percent', float('inf')),
                                          ('unit', 'decimal')])
def test_native_rates_reject_nonfinite_values_and_silent_unit_changes(column, bad):
    with duckdb.connect() as con:
        ensure(con)
        data = dict(source='nyfed', rate_id='SOFR', currency='USD',
                    effective_date='2026-11-05', rate_percent=3.92,
                    unit='percent_per_annum', retrieved_at='2026-11-07 09:00:00+00',
                    receipt_reference='receipt', provenance_status='raw_checksum_verified',
                    native_details='{}')
        data[column] = bad
        with pytest.raises(duckdb.ConstraintException):
            con.execute('INSERT INTO reference_rate_observations (' + ','.join(data) + ') VALUES (' +
                        ','.join('?' for _ in data) + ')', list(data.values()))
