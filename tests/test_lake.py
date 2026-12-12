from datetime import date
from decimal import Decimal

import duckdb
import pytest

from data_providers.client import MarketData
from data_providers.data.schema.cn import (
    FUTURES_DAILY_OBSERVATIONS_DDL, FUTURES_PRIOR_SETTLEMENTS_DDL, FUTURES_SESSION_SETTLEMENTS_DDL,
    OPTION_BAR_EXPIRY_EVIDENCE_DDL, OPTION_PRIOR_SETTLEMENTS_DDL,
)
from data_providers.data.schema.futures import DDL as FUTURES_DDL
from data_providers.data.schema.option_research import DDL as OPTION_DDL
from data_providers.data.schema.reference import US_EARNINGS_SCHEDULE_DDL
from data_providers.lake import STORES, Release, publish, verify
from data_providers.provenance import DDL as PROVENANCE_DDL


@pytest.fixture
def warehouse(tmp_path):
    for name, filename in STORES.items():
        path = tmp_path / filename
        path.parent.mkdir(parents=True, exist_ok=True)
        with duckdb.connect(str(path)) as con:
            if name == 'universe':
                con.execute('CREATE TABLE prices(symbol VARCHAR, date DATE, close DOUBLE, adj_close DOUBLE, source VARCHAR)')
                con.execute("INSERT INTO prices VALUES ('SPY','2025-01-02',100,99,'yahoo'), ('SPY','2026-01-02',105,104,'yahoo')")
            else:
                con.execute('CREATE TABLE sample(day DATE, value DOUBLE)')
                con.execute("INSERT INTO sample VALUES (NULL,NULL), ('2026-01-02',42)")
    return tmp_path


def test_release_pinning_incremental_and_private(warehouse):
    first = publish(warehouse)
    client = MarketData(warehouse)
    assert client.backend == 'parquet'
    status = client.status('us_prices')
    assert status['rows'] == 2 and status['time_max'] == '2026-01-02'
    assert status['release'] == first['release']
    assert client.read('us_prices')[0]['date'] == date(2025, 1, 2)
    with pytest.raises(PermissionError):
        client.read('fills')
    with duckdb.connect(str(warehouse / STORES['universe'])) as con:
        con.execute("UPDATE prices SET close=110 WHERE year(date)=2026")
    second = publish(warehouse, private=True)
    assert first['release'] != second['release']
    assert client.read('us_prices')[-1]['close'] == 105
    assert MarketData(warehouse).read('us_prices')[-1]['close'] == 110
    a = first['stores']['universe']['tables']['prices']['partitions']
    b = second['stores']['universe']['tables']['prices']['partitions']
    assert a[0]['path'] == b[0]['path']  # 2025 partition reused, 2026 replaced
    assert a[1]['path'] != b[1]['path']
    assert verify(warehouse)['ok']
    assert 'trades' not in first['stores']
    assert 'trades' in second['stores']
    out = warehouse / 'export'
    exported = MarketData(warehouse).export('us_prices', out)
    assert exported['release'] == second['release']
    assert exported['backend'] == 'parquet'


def test_failed_publication_keeps_current_and_failed_artifacts(warehouse):
    first = publish(warehouse)
    (warehouse / STORES['cn']).unlink()
    with pytest.raises(FileNotFoundError):
        publish(warehouse)
    assert Release(warehouse).id == first['release']
    assert list((warehouse / 'lake/snapshots').glob('.incomplete-*/failure.json'))


def test_earnings_schedule_as_of_filters_before_limit(warehouse):
    dataset = 'us_earnings_schedule'
    with duckdb.connect(str(warehouse / STORES['reference'])) as con:
        con.execute(US_EARNINGS_SCHEDULE_DDL)
        con.execute("""
            INSERT INTO us_earnings_schedule VALUES
                ('press', 'AAPL', '2024-02-01', 'publisher_report', '2024-01-09T08:00:00Z',
                 NULL, NULL, NULL, 'date-receipt', '2026-11-16T00:00:00Z'),
                ('press', 'AAPL', '2024-02-01', 'publisher_report', '2024-02-01T11:00:00Z',
                 '2024-02-01T22:00:00Z', NULL, NULL, 'call-receipt', '2026-11-16T00:00:00Z')
        """)
    release = publish(warehouse)
    for backend in ('duckdb', 'parquet'):
        client = MarketData(warehouse, backend=backend)
        event = dict(symbols=['AAPL'], start='2024-02-01', end='2024-02-01')
        rows = client.read_tagged(dataset, as_of='2024-02-01T05:59:59-05:00', limit=1, **event)
        assert len(rows) == 1 and rows[0]['scheduled_call_at'] is None
        assert rows[0]['source_receipt_id'] == 'date-receipt'
        rows = client.read(dataset, as_of='2024-02-01T06:00:00-05:00', **event)
        assert {row['receipt_id'] for row in rows} == {'date-receipt', 'call-receipt'}
        assert client.read(dataset, as_of='2024-01-09T07:59:59Z', **event) == []
        with pytest.raises(ValueError, match='UTC offset'):
            client.read(dataset, as_of='2024-02-01')
        exported = client.export(dataset, warehouse / f'as-of-{backend}',
                                 as_of='2024-01-31T23:00:00Z', **event)
        assert exported['rows'] == 1
    assert verify(warehouse, release['release'])['ok']


def test_theta_trade_projection_separates_session_vwap_and_source_zero(warehouse):
    digest = 'a' * 64
    traded = '{"vendor":{"count":"2","volume":"7","vwap":"1.25"}}'
    zero = '{"vendor":{"count":"0","volume":"0","vwap":"0"},"activity_state":"source_zero_count_and_volume"}'
    with duckdb.connect(str(warehouse / STORES['history'])) as con:
        con.execute(OPTION_DDL['option_reference_bars'])
        con.executemany("""
            INSERT INTO option_reference_bars (
                source, contract_id, underlying, interval_start, interval_end, nominal_seconds,
                price_basis, volume, receipt_sha256, raw_json
            ) VALUES (?, ?, 'SPX', '2026-01-02T14:30:00Z',
                      TIMESTAMPTZ '2026-01-02T14:30:00Z' + ? * INTERVAL '1 second',
                      ?, ?, ?, ?, ?)
        """, [
            ('thetadata_v3', 'trade', 300, 300, 'raw', 7, digest, traded),
            ('thetadata_v3', 'zero', 300, 300, 'raw', 0, digest, zero),
            ('thetadata_v3', 'unknown', 300, 300, 'raw', 0, digest, '{}'),
            ('thetadata_v3', 'unlinked', 300, 300, 'raw', 0, 'bad', zero),
            ('thetadata_v3', 'one-minute', 60, 60, 'raw', 7, digest, traded),
            ('thetadata_v3', 'short', 260, 300, 'raw', 7, digest, traded),
            ('thetadata_v3', 'derived', 300, 300, 'midpoint', 7, digest, traded),
            ('another_vendor', 'other', 300, 300, 'raw', 7, digest, traded),
        ])
    dataset = 'us_theta_option_trade_bars_5m'
    release = publish(warehouse)
    assert release['datasets'][dataset]['backing_table'] == 'option_reference_bars'
    views = {}
    for backend in ('duckdb', 'parquet'):
        client = MarketData(warehouse, backend=backend)
        assert client.status(dataset)['rows'] == 4
        assert client.status('us_option_reference_bars')['rows'] == 8
        assert 'vwap' not in {column['name'] for column in client.schema(dataset)}
        views[backend] = {row['contract_id']: row for row in client.read(
            dataset, symbols=['SPX'], start='2026-01-02', end='2026-01-02')}
        tagged = client.read_tagged(dataset, contract_ids=['trade'])[0]
        assert tagged['source_receipt_reference'] == digest
        assert tagged['source_receipt_reference_column'] == 'receipt_sha256'
        assert client.export(dataset, warehouse / backend, contract_ids=['zero'])['rows'] == 1
    assert views['duckdb'] == views['parquet']
    rows = views['parquet']
    assert rows['trade']['vendor_session_vwap'] == 1.25 and rows['trade']['trade_count'] == 2
    assert rows['zero']['activity_state'] == 'source_zero_count_and_volume'
    assert rows['zero']['trade_count'] == 0 and rows['zero']['vendor_session_vwap'] == 0
    assert rows['unknown']['activity_state'] == rows['unlinked']['activity_state'] == 'unqualified'
    assert rows['unknown']['trade_count'] is None and rows['unknown']['vendor_session_vwap'] is None
    assert MarketData(warehouse).read('us_prices')


def test_cn_futures_session_settlement_keeps_report_receipt(warehouse):
    with duckdb.connect(str(warehouse / STORES['cn'])) as con:
        con.execute(FUTURES_SESSION_SETTLEMENTS_DDL)
        con.execute(PROVENANCE_DDL['source_receipts'])
        con.execute("""INSERT INTO source_receipts(receipt_id,datasource_tag,provider,raw_path,
            raw_sha256,original_receipt_path,original_receipt_sha256,provenance_status) VALUES
            ('indexed-report','cffex_official_daily','CFFEX','report.csv',
             repeat('a',64),'receipt.json',repeat('b',64),'raw_checksum_verified')""")
        con.execute("""INSERT INTO futures_session_settlements VALUES
            ('CFFEX', 'IF', 'IF2611', '2026-11-13', 'cffex_official_daily',
             4512.6, '今结算', 'indexed-report', NULL),
            ('CFFEX', 'IF', 'IF2612', '2026-11-13', 'different_source',
             4500.0, '今结算', 'indexed-report', NULL),
            ('CFFEX', 'IF', 'IF2701', '2026-11-13', 'cffex_official_daily',
             4505.0, '今结算', 'unindexed-report', NULL)""")
        with pytest.raises(duckdb.ConstraintException):
            con.execute("UPDATE futures_session_settlements SET settlement=0")
    release = publish(warehouse)['release']
    for client in (MarketData(warehouse, backend='duckdb'), MarketData(warehouse, release=release)):
        rows = client.read_tagged('cn_futures_session_settlements', venue='CFFEX', symbols=['IF'])
        by_contract = {row['contract']: row for row in rows}
        row = by_contract['IF2611']
        assert row['settlement'] == Decimal('4512.6')
        assert row['source_receipt_id'] == 'indexed-report'
        assert row['provenance_status'] == 'indexed_receipt_reference_linked'
        assert row['available_at'] is None
        for contract in ('IF2612', 'IF2701'):
            assert by_contract[contract]['provenance_status'] == 'recorded_source_unlinked'


def test_cn_option_expiry_evidence_preserves_legacy_expiry(warehouse):
    with duckdb.connect(str(warehouse / STORES['cn'])) as con:
        con.execute("""CREATE TABLE option_bars(
            source VARCHAR, contract VARCHAR, day DATE, product VARCHAR, expiry DATE)""")
        con.execute("""INSERT INTO option_bars VALUES
            ('akshare_czce_ma', 'MA601C2000', '2025-11-19', 'MA', NULL)""")
        con.execute(OPTION_BAR_EXPIRY_EVIDENCE_DDL)
        con.execute("""INSERT INTO option_bar_expiry_evidence VALUES
            ('akshare_czce_ma', 'MA601C2000', '2025-11-19', 'CZCE', 'MA', 2000, 'C',
             '2025-12-10', 'czce_official_option_reference', '2025-11-18', 'earlier',
             '2025-11-20', 'later', 'bracketing_reports')""")
        with pytest.raises(duckdb.ConstraintException):
            con.execute("UPDATE option_bar_expiry_evidence SET corroborating_receipt_id=NULL")
    release = publish(warehouse)['release']
    for client in (MarketData(warehouse, backend='duckdb'), MarketData(warehouse, release=release)):
        bar, = client.read('cn_option_bars', symbols=['MA'])
        evidence, = client.read('cn_option_bar_expiry_evidence', symbols=['MA'], source=bar['source'])
        assert (evidence['contract'], evidence['day']) == (bar['contract'], bar['day'])
        assert bar['expiry'] is None
        assert evidence['expiry'] == date(2025, 12, 10)
        assert evidence['evidence_method'] == 'bracketing_reports'
        assert (evidence['expiry_receipt_id'], evidence['corroborating_receipt_id']) == ('earlier', 'later')


@pytest.mark.parametrize("method,report_day,corroborating_day,expiry", [
    ("same_session", "2025-11-19", None, "2025-12-10"),
    ("reported_expiry_boundary", "2025-11-18", None, "2025-11-19"),
    ("reported_listing_boundary", "2025-11-20", None, "2025-12-10"),
    ("reported_contract_lifecycle", "2025-11-20", None, "2025-12-10"),
    ("observed_series_expiry", "2025-12-10", "2025-12-11", "2025-12-10"),
    ("calendar_rule_and_last_retained_trade", "2025-12-10", None, "2025-12-10"),
    ("matching_series_expiry_notices", "2025-11-17", "2025-11-18", "2025-12-10"),
    ("series_expiry_notice_and_calendar", "2025-11-17", "2024-12-17", "2025-12-10"),
    ("matching_lifecycle_reports", "2025-11-20", "2025-11-21", "2025-12-10"),
])
def test_cn_option_expiry_evidence_methods(method, report_day, corroborating_day, expiry):
    with duckdb.connect() as con:
        con.execute(OPTION_BAR_EXPIRY_EVIDENCE_DDL)
        con.execute("""INSERT INTO option_bar_expiry_evidence VALUES
            ('akshare_czce_ma', 'MA601C2000', '2025-11-19', 'CZCE', 'MA', 2000, 'C',
             ?, 'czce_official_option_reference', ?, 'first', ?, ?, ?)""",
                    [expiry, report_day, corroborating_day, 'second' if corroborating_day else None, method])
        with pytest.raises(duckdb.ConstraintException):
            con.execute("UPDATE option_bar_expiry_evidence SET evidence_method='unknown'")


def test_series_expiry_notices_require_two_independent_receipts_before_expiry():
    with duckdb.connect() as con:
        con.execute(OPTION_BAR_EXPIRY_EVIDENCE_DDL)
        insert = """INSERT INTO option_bar_expiry_evidence VALUES
            ('sina_all_strikes', 'c2611C2100', '2026-10-22', 'DCE', 'C', 2100, 'C',
             '2026-10-23', 'dce_expiry_broker_notices_v1', '2026-10-16', 'first',
             ?, ?, 'matching_series_expiry_notices')"""
        for invalid in [(None, 'second'), ('2026-10-19', 'first'), ('2026-10-24', 'second')]:
            with pytest.raises(duckdb.ConstraintException):
                con.execute(insert, invalid)
        con.execute(insert, ['2026-10-19', 'second'])


def test_cn_option_prior_settlement_retains_distinct_report_date_and_receipts(warehouse):
    with duckdb.connect(str(warehouse / STORES['cn'])) as con:
        con.execute(OPTION_PRIOR_SETTLEMENTS_DDL)
        con.execute("""INSERT INTO option_prior_settlements VALUES
            ('shfe_official_daily', 'INE', 'SC', 'sc2612C500', '2026-11-09', '2026-11-10',
             500, 'C', '2026-11-12', 13.25, 'PRESETTLEMENTPRICE', 'prices', 'terms', NULL)""")
        with pytest.raises(duckdb.ConstraintException):
            con.execute("UPDATE option_prior_settlements SET report_day=day")
        with pytest.raises(duckdb.ConstraintException):
            con.execute("UPDATE option_prior_settlements SET expiry='2026-11-08'")
        con.execute("UPDATE option_prior_settlements SET expiry=NULL")
    release = publish(warehouse)['release']
    for client in (MarketData(warehouse, backend='duckdb'), MarketData(warehouse, release=release)):
        row, = client.read_tagged('cn_option_prior_settlements', venue='INE', symbols=['SC'])
        assert row['day'] == date(2026, 11, 9)
        assert row['report_day'] == date(2026, 11, 10)
        assert row['settlement'] == Decimal('13.25')
        assert (row['source_receipt_id'], row['membership_receipt_id']) == ('prices', 'terms')
        assert row['available_at'] is None
        assert row['expiry'] is None


def test_cn_prior_settlement_does_not_occupy_daily_bar_key(warehouse):
    with duckdb.connect(str(warehouse / STORES['cn'])) as con:
        con.execute(FUTURES_PRIOR_SETTLEMENTS_DDL)
        con.execute("""
            INSERT INTO futures_prior_settlements VALUES
            ('INE', 'SC', 'sc2612', '2026-11-06', 'shfe_official_daily',
             '2026-11-09', 500.123, 'PRESETTLEMENTPRICE', 'price', 'membership', NULL)
        """)
        con.execute("""
            CREATE TABLE futures_daily(venue VARCHAR, product VARCHAR, contract VARCHAR, day DATE,
                close DOUBLE, volume DOUBLE, source VARCHAR)
        """)
        con.execute("""
            INSERT INTO futures_daily VALUES
            ('INE', 'SC', 'sc2612', '2026-11-06', 501, 100, 'shfe_official_daily')
        """)
    release = publish(warehouse)['release']
    for client in (MarketData(warehouse, backend='duckdb'), MarketData(warehouse, release=release)):
        settlement, = client.read_tagged('cn_futures_prior_settlements', venue='INE')
        assert settlement['settlement'] == Decimal('500.123')
        assert settlement['source_receipt_id'] == 'price'
        assert settlement['membership_receipt_id'] == 'membership'
        assert settlement['report_day'] == date(2026, 11, 9)
        assert settlement['available_at'] is None
        daily, = client.read('cn_daily', venue='INE')
        assert daily['close'] == 501
        assert daily['volume'] == 100


def test_cfe_ux_native_report_preserves_price_code_and_receipt(warehouse):
    table = 'cfe_ux_daily_settlement_reports'
    with duckdb.connect(str(warehouse / STORES['history'])) as con:
        con.execute(f'CREATE TABLE {table} ({FUTURES_DDL[table]})')
        con.execute(f"""
            INSERT INTO {table} VALUES
            ('cboe_native', 'CFE', 'UX', '2026-11-02', 'UX1A/X6 P1000',
             '2026-11-02', 10, 'P', 'CFE:VXX6:2026-11-18',
             NULL, 'CAB', 'F', 0, NULL, 'daily-report')
        """)
    release = publish(warehouse)['release']
    for client in (MarketData(warehouse, backend='duckdb'), MarketData(warehouse, release=release)):
        row, = client.read_tagged('us_cfe_ux_daily_settlement_reports', symbols=['UX'])
        assert row['native_symbol'] == 'UX1A/X6 P1000'
        assert row['settle'] is None
        assert row['native_price_code'] == 'CAB'
        assert row['source_receipt_id'] == 'daily-report'
        assert row['available_at'] is None
        assert 'contract_id' not in row


def test_tampering_and_missing_never_fall_back(warehouse):
    manifest = publish(warehouse)
    partition = manifest['stores']['universe']['tables']['prices']['partitions'][0]
    path = warehouse / 'lake' / partition['path']
    path.write_bytes(b'broken')
    with pytest.raises(ValueError, match='Checksum'):
        verify(warehouse)
    (warehouse / 'lake/CURRENT').write_text('../escape')
    with pytest.raises(ValueError):
        MarketData(warehouse)


@pytest.mark.parametrize('workers', [2, 4])
def test_parallel_verification_matches_serial(warehouse, workers):
    manifest = publish(warehouse, private=True)
    assert verify(warehouse, manifest['release'], workers=workers) == verify(warehouse)


@pytest.mark.parametrize('damage', ['rows', 'schema_sha256', 'sha256', 'fingerprint'])
def test_parallel_verification_rejects_manifest_damage(warehouse, damage):
    import json

    manifest = publish(warehouse)
    entry = manifest['stores']['universe']['tables']['prices']
    if damage == 'rows':
        entry['rows'] += 1
    elif damage == 'schema_sha256':
        entry['schema_sha256'] = 'invalid'
    else:
        entry['partitions'][0][damage] = 'invalid'
    path = warehouse / 'lake/snapshots' / manifest['release'] / 'manifest.json'
    path.write_text(json.dumps(manifest))
    with pytest.raises(ValueError):
        verify(warehouse, workers=4)


@pytest.mark.parametrize('workers', [0, 5, True, 1.5, '4'])
def test_verification_rejects_invalid_workers(tmp_path, workers):
    with pytest.raises(ValueError, match='Verification workers'):
        verify(tmp_path / 'missing', workers=workers)


def test_missing_reads_do_not_create_runtime(tmp_path):
    home = tmp_path / 'missing'
    with pytest.raises(FileNotFoundError):
        MarketData(home, backend='parquet')
    with pytest.raises(FileNotFoundError):
        MarketData(home).read('us_prices')
    assert not home.exists()


def test_source_month_iv_storage_and_tagged_projection(warehouse):
    from data_providers.provenance import ensure
    with duckdb.connect(str(warehouse / STORES['history'])) as con:
        ensure(con)
        for source, day, value in [('broker', '2026-09-30', .2),
                                   ('broker', '2026-10-01', .3),
                                   ('vendor', '2026-10-01', .4)]:
            con.execute('''INSERT INTO iv_observations_v2
                (instrument_id,stored_underlying,market,day,source,datasource_tag,
                 method_id,iv_value,provenance_status)
                 VALUES ('SPY','SPY','US',?,?,?,?,?,'legacy_recorded_unlinked')''',
                        [day, source, source, 'native_v1', value])
    first = publish(warehouse)
    table = first['stores']['history']['tables']['iv_observations_v2']
    assert table['partition_granularity'] == 'datasource_month'
    assert len(table['partitions']) == 3
    assert all('datasource=' in part['path'] for part in table['partitions'])
    for backend in ['duckdb', 'parquet']:
        rows = MarketData(warehouse, backend=backend).read_tagged(
            'iv_observations_v2', source='vendor', columns=['iv_value'])
        assert rows[0]['iv_value'] == .4
        assert rows[0]['datasource_tag'] == 'vendor'
        assert rows[0]['consistency_tag'] == 'cross_source_inconsistent'
        assert rows[0]['comparison_status'] == 'not_compared'
    with duckdb.connect(str(warehouse / STORES['history'])) as con:
        con.execute("UPDATE iv_observations_v2 SET iv_value=.5 WHERE source='broker' AND day='2026-10-01'")
    second = publish(warehouse)
    after = second['stores']['history']['tables']['iv_observations_v2']['partitions']
    paths = {(p['datasource_tag'], p['month']): p['path'] for p in table['partitions']}
    reused = sum(p['path'] == paths[p['datasource_tag'], p['month']] for p in after)
    assert reused == 2
    assert verify(warehouse)['ok']


@pytest.mark.parametrize(('dataset', 'store', 'table', 'contract_column', 'symbol_column'), [
    ('us_futures_daily', 'history', 'us_futures_daily', 'contract_id', 'root'),
    ('us_futures_option_settlements', 'history', 'us_futures_option_settlements', 'contract_id', 'root'),
    ('cn_option_bars', 'cn', 'option_bars', 'contract', 'product'),
    ('us_daily', 'history', 'underlying_daily', 'symbol', 'native_symbol'),
])
def test_explicit_contract_receipt_membership_is_pinned_and_unambiguous(
        warehouse, dataset, store, table, contract_column, symbol_column):
    import json
    from data_providers.provenance import ensure
    with duckdb.connect(str(warehouse / STORES[store])) as con:
        ensure(con)
        con.execute(f"CREATE TABLE {table}(source VARCHAR, {contract_column} VARCHAR, "
                    f"day DATE, settle DOUBLE, {symbol_column} VARCHAR DEFAULT 'VIX')")
        con.executemany(f'INSERT INTO {table}(source,{contract_column},day,settle) VALUES (?,?,?,?)',
                        [('cboe', name, '2026-10-23', 10.0) for name in 'ABCDEFGH'])

        parameter = 'instrument_ids' if dataset == 'us_daily' else 'contract_ids'

        def receipt(rid, contracts, *, source='cboe', day='2026-10-23', dataset=dataset, raw='a'*64,
                    membership_parameter=parameter):
            con.execute('''INSERT INTO source_receipts VALUES
                (?,?, 'cboe','endpoint',?, 'raw',?, 'receipt',?,NULL,'raw_checksum_verified')''',
                        [rid, source, json.dumps({'dataset': dataset, 'day': day,
                                                  membership_parameter: contracts}), raw, 'b'*64])
        receipt('unique', ['A'])
        receipt('wrong_source', ['C'], source='other')
        receipt('wrong_day', ['D'], day='2026-10-22')
        receipt('ambiguous1', ['E'])
        receipt('ambiguous2', ['E'])
        receipt('wrong_dataset', ['F'], dataset='unrelated')
        receipt('unverified_raw', ['G'], raw=None)
        receipt('malformed_membership', 'H')
        if dataset == 'us_daily':
            receipt('wrong_membership_field', ['B'], membership_parameter='contract_ids')
    release = publish(warehouse)['release']
    for backend in ['duckdb', 'parquet']:
        client = MarketData(warehouse, backend=backend)
        original = client.read(dataset)
        assert all('source_receipt_id' not in row for row in original)
        rows = client.read_tagged(dataset, columns=[contract_column, 'settle'])
        linked = {row[contract_column]: row for row in rows}
        assert linked['A']['source_receipt_id'] == 'unique'
        assert linked['A']['provenance_status'] == 'explicit_receipt_membership_linked'
        assert linked['A']['source_receipt_reference_column'] == 'source_receipts.native_parameters.' + parameter
        assert all(linked[name]['source_receipt_id'] is None for name in 'BCDEFGH')
        assert all(row['datasource_tag'] == 'cboe' for row in rows)
    with duckdb.connect(str(warehouse / STORES[store])) as con:
        con.execute("INSERT INTO source_receipts SELECT 'later',datasource_tag,provider,endpoint,"
                    "native_parameters,raw_path,raw_sha256,original_receipt_path,"
                    "original_receipt_sha256,received_at,provenance_status FROM source_receipts "
                    "WHERE receipt_id='unique'")
    assert MarketData(warehouse, backend='duckdb').read_tagged(dataset)[0]['source_receipt_id'] is None
    assert MarketData(warehouse, backend='parquet', release=release).read_tagged(dataset)[0]['source_receipt_id'] == 'unique'


@pytest.mark.parametrize('dataset', ['us_futures_daily', 'us_futures_option_daily'])
def test_futures_archive_receipt_covers_exact_contract_days(warehouse, dataset):
    import json
    from data_providers.provenance import ensure

    with duckdb.connect(str(warehouse / STORES['history'])) as con:
        ensure(con)
        con.execute(f"CREATE TABLE {dataset}(source VARCHAR, contract_id VARCHAR, day DATE, root VARCHAR DEFAULT 'VIX')")
        con.executemany(f'INSERT INTO {dataset}(source,contract_id,day) VALUES (?,?,?)', [
            ('cboe', 'A', '2026-10-21'), ('cboe', 'A', '2026-10-22'), ('cboe', 'A', '2026-10-23'),
            ('cboe', 'B', '2026-10-21'), ('cboe', 'C', '2026-10-21'), ('other', 'A', '2026-10-21'),
            ('cboe', 'D', '2026-10-21'), ('cboe', 'E', '2026-10-21'),
        ])

        def receipt(rid, contracts, **membership):
            parameters = json.dumps({'dataset': dataset, 'contract_ids': contracts, **membership})
            con.execute('''INSERT INTO source_receipts VALUES
                (?,'cboe','cboe','archive',?,'raw',?,'receipt',?,NULL,'raw_checksum_verified')''',
                        [rid, parameters, 'a' * 64, 'b' * 64])

        receipt('archive', ['A'], days=['2026-10-21', '2026-10-22'])
        receipt('ambiguous', ['A'], day='2026-10-22')
        receipt('multiple_contracts', ['B', 'C'], days=['2026-10-21'])
        receipt('both_date_fields', ['D'], day='2026-10-21', days=['2026-10-21'])
        receipt('invalid_days', ['E'], days={'2026-10-21': True})
    release = publish(warehouse)['release']
    for backend in ('duckdb', 'parquet'):
        client = MarketData(warehouse, backend=backend, release=release if backend == 'parquet' else None)
        assert all('source_receipt_id' not in row for row in client.read(dataset))
        links = {(r['source'], r['contract_id'], str(r['day'])): r['source_receipt_id']
                 for r in client.read_tagged(dataset)}
        assert {key: rid for key, rid in links.items() if rid is not None} == {
            ('cboe', 'A', '2026-10-21'): 'archive',
        }


def test_futures_product_receipts_require_native_venue_and_pinned_membership(warehouse):
    import json
    from data_providers.provenance import ensure
    with duckdb.connect(str(warehouse / STORES['history'])) as con:
        ensure(con)
        con.execute('CREATE TABLE us_futures_products(source VARCHAR,product_code VARCHAR,'
                    'venue VARCHAR,day DATE,name VARCHAR,details JSON)')
        con.executemany('INSERT INTO us_futures_products VALUES (?,?,?,?,?,NULL)',
                        [('native', 'ES', venue, '2026-11-06', 'native product')
                         for venue in ['XCME', 'XCBT', None]])
        parameters = json.dumps({'dataset': 'us_futures_products', 'day': '2026-11-06',
                                 'product_ids': ['XCME:ES']})
        con.execute('''INSERT INTO source_receipts VALUES
            ('one','native','massive','products',?,'raw',?,'receipt',?,NULL,
             'raw_checksum_verified')''', [parameters, 'a'*64, 'b'*64])
    release = publish(warehouse)['release']
    for backend in ['duckdb', 'parquet']:
        client = MarketData(warehouse, backend=backend)
        assert all('source_receipt_id' not in row for row in client.read('us_futures_products'))
        rows = client.read_tagged('us_futures_products', columns=['product_code', 'venue'])
        by_venue = {row['venue']: row for row in rows}
        assert by_venue['XCME']['source_receipt_id'] == 'one'
        assert by_venue['XCME']['source_receipt_reference_column'].endswith('.product_ids')
        assert by_venue['XCBT']['source_receipt_id'] is None
        assert by_venue[None]['source_receipt_id'] is None
    with duckdb.connect(str(warehouse / STORES['history'])) as con:
        con.execute("INSERT INTO source_receipts SELECT 'two',datasource_tag,provider,endpoint,"
                    "native_parameters,raw_path,raw_sha256,original_receipt_path,"
                    "original_receipt_sha256,received_at,provenance_status FROM source_receipts")
    rows = MarketData(warehouse, backend='duckdb').read_tagged('us_futures_products')
    assert all(row['source_receipt_id'] is None for row in rows)
    rows = MarketData(warehouse, backend='parquet', release=release).read_tagged('us_futures_products')
    assert next(row for row in rows if row['venue'] == 'XCME')['source_receipt_id'] == 'one'


def test_contract_history_receipts_match_raw_and_session_and_stay_pinned(warehouse):
    import json
    from data_providers.provenance import ensure
    with duckdb.connect(str(warehouse / STORES['history'])) as con:
        ensure(con)
        con.execute('CREATE TABLE option_contract_history(source VARCHAR,contract_id VARCHAR,'
                    'underlying VARCHAR,session_date DATE,receipt_sha256 VARCHAR,retrieved_at TIMESTAMP)')
        con.execute("INSERT INTO option_contract_history VALUES "
                    "('native','A','SPY','2026-11-06',?,NULL),"
                    "('native','B','SPY','2026-11-06',?,NULL),"
                    "('native','C','SPY',NULL,?,'2026-11-06')", ['a'*64]*3)
        for rid, contract, raw in [('one', 'A', 'a'*64), ('wrong_raw', 'B', 'c'*64),
                                   ('retrieval_only', 'C', 'a'*64)]:
            con.execute('INSERT INTO source_receipts VALUES (?,?,?, ?,?,?,?, ?,?,NULL,?)',
                        [rid,'native','native','endpoint',json.dumps(dict(
                            dataset='us_option_contract_history',day='2026-11-06',contract_ids=[contract])),
                         'raw',raw,'receipt','b'*64,'raw_checksum_verified'])
    release = publish(warehouse)['release']
    for backend in ['duckdb', 'parquet']:
        client = MarketData(warehouse, backend=backend, **({'release': release} if backend=='parquet' else {}))
        original = client.read('us_option_contract_history')
        assert original[0]['receipt_sha256'] == 'a'*64 and 'source_receipt_reference' not in original[0]
        linked = {r['contract_id']: r for r in client.read_tagged(
            'us_option_contract_history', columns=['contract_id'])}
        assert linked['A']['source_receipt_reference'] == 'one'
        assert linked['B']['source_receipt_reference'] is None
        assert linked['C']['source_receipt_reference'] is None
    with duckdb.connect(str(warehouse / STORES['history'])) as con:
        con.execute("INSERT INTO source_receipts SELECT 'second',datasource_tag,provider,endpoint,"
                    "native_parameters,raw_path,raw_sha256,original_receipt_path,"
                    "original_receipt_sha256,received_at,provenance_status FROM source_receipts WHERE receipt_id='one'")
    live = MarketData(warehouse, backend='duckdb').read_tagged('us_option_contract_history')
    assert next(r for r in live if r['contract_id']=='A')['source_receipt_reference'] is None
    pinned = MarketData(warehouse, backend='parquet', release=release).read_tagged('us_option_contract_history')
    assert next(r for r in pinned if r['contract_id']=='A')['source_receipt_reference'] == 'one'


@pytest.mark.parametrize("dataset", [None, "option_contract_history"])
def test_contract_indexed_receipt_projection_preserves_verified_foreign_key(warehouse, dataset):
    import json
    from data_providers.provenance import ensure
    rid = 'a'*64
    parameters = {'as_of': '2026-11-06', 'contract_ids': ['A']}
    if dataset is not None:
        parameters['dataset'] = dataset
    with duckdb.connect(str(warehouse / STORES['history'])) as con:
        ensure(con)
        con.execute('CREATE TABLE option_contract_history(source VARCHAR,contract_id VARCHAR,'
                    'underlying VARCHAR,session_date DATE,receipt_sha256 VARCHAR)')
        con.execute("INSERT INTO option_contract_history VALUES ('native','A','SPY','2026-11-06',?)",[rid])
        con.execute('INSERT INTO source_receipts VALUES (?,?,?, ?,?,?,?, ?,?,NULL,?)',
                    [rid,'native','native','endpoint',json.dumps(parameters),
                     'raw','b'*64,'original','c'*64,'raw_checksum_verified'])
    release=publish(warehouse)['release']
    for backend in ('duckdb','parquet'):
        client=MarketData(warehouse,backend=backend,**({'release':release} if backend=='parquet' else {}))
        rows=client.read_tagged('us_option_contract_history',columns=['contract_id'])
        assert len(rows)==1 and rows[0]['source_receipt_reference']==rid
        assert rows[0]['source_receipt_reference_column']=='receipt_sha256'
        assert rows[0]['provenance_status']=='indexed_receipt_reference_linked'
        assert 'receipt_sha256' not in rows[0]
        assert client.read('us_option_contract_history')[0]['receipt_sha256']==rid


def test_native_dividend_amounts_and_unknown_clocks_survive_both_stores(warehouse):
    from datetime import datetime,UTC
    from data_providers.data.schema.dividends import ensure
    from data_providers.providers.native_dividends import normalize,SOURCE
    native=dict(id='native-event',ticker='NVDA',ex_dividend_date='2025-03-05',
                cash_amount=0.04,split_adjusted_cash_amount=0.004)
    values=normalize(native,canonical='NVDA',receipt_id='receipt-1',raw_sha256='a'*64,
                     retrieved_at=datetime(2026,11,7,tzinfo=UTC))
    with duckdb.connect(str(warehouse/STORES['history'])) as con:
        ensure(con)
        con.execute('INSERT INTO dividend_observations VALUES ('+','.join('?' for _ in values)+')',values)
    release=publish(warehouse)['release']
    for backend in ('duckdb','parquet'):
        client=MarketData(warehouse,backend=backend,**({'release':release} if backend=='parquet' else {}))
        row,=client.read_tagged('us_dividend_observations',symbols=['NVDA'],
            start='2025-03-05',end='2025-03-05',source=SOURCE,
            columns=['cash_amount','split_adjusted_cash_amount','currency','available_at','source_event_time'])
        assert (row['cash_amount'],row['split_adjusted_cash_amount'])==(0.04,0.004)
        assert row['currency'] is row['available_at'] is row['source_event_time'] is None
        assert row['datasource_tag']==SOURCE and row['source_receipt_reference']=='receipt-1'


def test_futures_contract_receipts_use_native_asof_and_leave_legacy_unlinked(warehouse):
    import json
    from data_providers.provenance import ensure
    with duckdb.connect(str(warehouse / STORES['history'])) as con:
        ensure(con)
        con.execute('CREATE TABLE us_futures_contracts(source VARCHAR,contract_id VARCHAR,'
                    'root VARCHAR,captured_utc TIMESTAMP,details JSON)')
        for cid, details in [('native', {'native': {'date': '2026-11-06'}}),
                             ('legacy', {'unrelated': '2026-11-06'}),
                             ('invalid', {'native': {'date': 'not a date'}}),
                             ('other_day', {'native': {'date': '2026-11-05'}})]:
            con.execute('INSERT INTO us_futures_contracts VALUES (?,?,?,?,?)',
                        ['vendor', cid, 'ES', '2026-11-07 08:00:00', json.dumps(details)])
        params = json.dumps({'dataset': 'us_futures_contracts', 'day': '2026-11-06',
                             'contract_ids': ['native', 'legacy', 'invalid', 'other_day']})
        con.execute('''INSERT INTO source_receipts VALUES
            ('receipt','vendor','massive','contracts',?,'raw',?,'original',?,NULL,
             'raw_checksum_verified')''', [params, 'a'*64, 'b'*64])
    release = publish(warehouse)['release']
    for backend in ['duckdb', 'parquet']:
        rows = MarketData(warehouse, backend=backend).read_tagged('us_futures_contracts')
        by_id = {row['contract_id']: row for row in rows}
        assert by_id['native']['source_receipt_id'] == 'receipt'
        assert all(by_id[cid]['source_receipt_id'] is None
                   for cid in ['legacy', 'invalid', 'other_day'])
    with duckdb.connect(str(warehouse / STORES['history'])) as con:
        con.execute("INSERT INTO source_receipts SELECT 'ambiguous',datasource_tag,provider,"
                    "endpoint,native_parameters,raw_path,raw_sha256,original_receipt_path,"
                    "original_receipt_sha256,received_at,provenance_status FROM source_receipts")
    rows = MarketData(warehouse, backend='duckdb').read_tagged('us_futures_contracts')
    assert all(row['source_receipt_id'] is None for row in rows)
    rows = MarketData(warehouse, backend='parquet', release=release).read_tagged('us_futures_contracts')
    assert next(row for row in rows if row['contract_id'] == 'native')['source_receipt_id'] == 'receipt'


def test_parquet_readers_do_not_lock_ingestion(warehouse):
    from data_providers.lake import connect_store
    publish(warehouse)
    reader = connect_store(warehouse, "universe", backend="parquet")
    try:
        with duckdb.connect(str(warehouse / STORES['universe'])) as writer:
            writer.execute("UPDATE prices SET close=999")
        assert reader.execute('SELECT max(close) FROM prices').fetchone()[0] == 105
    finally:
        reader.close()


def test_empty_tables_types_and_sql_aliases(warehouse, monkeypatch):
    from data_providers.data import db
    with duckdb.connect(str(warehouse / STORES['reference'])) as con:
        con.execute('CREATE TABLE empty(ts TIMESTAMPTZ, payload BLOB, amount DECIMAL(18,6))')
        con.execute('CREATE TABLE special(payload JSON, n HUGEINT, raw BLOB, ts TIMESTAMPTZ, amount DECIMAL(18,6))')
        con.execute("INSERT INTO special VALUES ('{\"a\": 1}', 12345678901234567890123456789, '\\x00\\xff', '2026-01-02 09:00:00.123456+08', 42.123456)")
        con.execute('CREATE VIEW projected AS SELECT * FROM special')
    publish(warehouse, private=True)
    monkeypatch.setattr(db, 'ROOT', warehouse)
    with db.connect(log='ro', history='ro', reference='ro', universe=True) as con:
        assert con.execute('SELECT count(*) FROM yh.prices').fetchone()[0] == 2
        assert con.execute('SELECT count(*) FROM mh.sample').fetchone()[0] == 2
        assert con.execute('SELECT count(*) FROM ref.empty').fetchone()[0] == 0
        assert con.execute('SELECT typeof(payload),n FROM ref.projected').fetchone() == ('JSON',12345678901234567890123456789)
        assert con.execute("SELECT raw, strftime(ts, '%H:%M:%S.%f'), amount::VARCHAR FROM ref.projected").fetchone() == (b'\x00\xff', '01:00:00.123456', '42.123456')
        assert con.execute('SELECT count(*) FROM sample').fetchone()[0] == 2


def test_publish_lock_and_atomic_failure(warehouse, monkeypatch):
    import fcntl

    from data_providers import lake
    first = publish(warehouse)
    with (warehouse / 'var/maintenance/writer.lock').open('a') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        with pytest.raises(RuntimeError, match='active'):
            publish(warehouse)
    original = lake.os.replace
    def fail_pointer(src, dst):
        if str(dst).endswith('/CURRENT'):
            raise OSError('injected pointer failure')
        return original(src, dst)
    monkeypatch.setattr(lake.os, 'replace', fail_pointer)
    with pytest.raises(OSError, match='injected'):
        publish(warehouse)
    assert Release(warehouse).id == first['release']
    assert verify(warehouse)['ok']


def test_release_manifest_paths_cannot_escape(warehouse):
    import json
    manifest = publish(warehouse)
    path = warehouse / 'lake/snapshots' / manifest['release'] / 'manifest.json'
    manifest['stores']['universe']['tables']['prices']['partitions'][0]['path'] = '../../outside.parquet'
    path.write_text(json.dumps(manifest))
    with pytest.raises(ValueError, match='escapes'):
        MarketData(warehouse).read('us_prices')


def test_breaking_schema_requires_explicit_migration(warehouse):
    first = publish(warehouse)
    with duckdb.connect(str(warehouse / STORES['universe'])) as con:
        con.execute('ALTER TABLE prices DROP COLUMN adj_close')
    with pytest.raises(ValueError, match='Breaking schema'):
        publish(warehouse)
    assert Release(warehouse).id == first['release']
    migrated = publish(warehouse, allow_schema_change=True)
    assert migrated['release'] != first['release']


@pytest.mark.parametrize('batch_rows', [1, 2, 250_000])
def test_daily_exact_comparison_preserves_nulls_extras_and_multiplicity(batch_rows):
    from data_providers.lake import exact_mismatch
    with duckdb.connect() as con:
        con.execute("SET TimeZone='UTC'")
        con.execute('CREATE TABLE a(ts TIMESTAMPTZ, value INTEGER)')
        con.execute("INSERT INTO a VALUES ('2026-01-01 23:59:59+00',1), ('2026-01-02 00:00:00+00',2), (NULL,3), (NULL,3)")
        con.execute('CREATE TABLE b AS SELECT * FROM a')
        check = lambda: exact_mismatch(con, 'SELECT * FROM a', 'SELECT * FROM b', time_col='ts', rows=250001,
                                      temporal_batch_rows=batch_rows)
        assert not check()
        con.execute('INSERT INTO b VALUES (NULL,3)')
        assert check()
        con.execute('DELETE FROM b'); con.execute('INSERT INTO b SELECT * FROM a')
        con.execute("INSERT INTO b VALUES ('2026-02-01 00:00:00+00',4)")
        assert check()
        con.execute('DELETE FROM b'); con.execute('INSERT INTO b SELECT * FROM a')
        con.execute('UPDATE b SET value=9 WHERE value=2')
        assert check()
        assert exact_mismatch(con, 'SELECT * FROM a', 'SELECT * FROM b')


def test_bucketed_exact_comparison_preserves_values_nulls_and_multiplicity():
    from data_providers.lake import exact_mismatch
    with duckdb.connect() as con:
        con.execute('CREATE TABLE a(receipt_id VARCHAR, payload JSON)')
        con.execute("""INSERT INTO a VALUES
            ('one','{"value":1}'), ('one','{"value":1}'),
            ('two','{"value":2}'), (NULL,'{"value":3}')""")
        con.execute('CREATE TABLE b AS SELECT * FROM a')
        check = lambda: exact_mismatch(con, 'SELECT * FROM a', 'SELECT * FROM b',
                                        bucket_key='receipt_id')
        assert not check()
        for mutation in [
            "INSERT INTO b VALUES ('one','{\"value\":1}')",
            "UPDATE b SET payload='{\"value\":4}' WHERE receipt_id='two'",
            "DELETE FROM b WHERE receipt_id IS NULL",
            "UPDATE b SET receipt_id='another' WHERE receipt_id='two'",
            "INSERT INTO b VALUES (NULL,'{\"value\":3}')",
        ]:
            con.execute('DELETE FROM b'); con.execute('INSERT INTO b SELECT * FROM a')
            con.execute(mutation)
            assert check(), mutation


@pytest.mark.parametrize('via_settings', [False, True])
def test_wide_receipts_publish_bounded_groups_and_exact_json(warehouse, via_settings, monkeypatch):
    from data_providers import lake
    from data_providers.lake import connect_store
    with duckdb.connect(str(warehouse / STORES['history'])) as con:
        con.execute('''CREATE TABLE source_receipts(
            receipt_id VARCHAR, datasource_tag VARCHAR,
            received_at TIMESTAMP, native_parameters JSON)''')
        con.execute('''INSERT INTO source_receipts
            SELECT 'r'||i, 'native_test', TIMESTAMP '2026-11-08 00:00:00',
            to_json(struct_pack(id:=i, contract_ids:=[repeat('native-contract-',100)]))
            FROM range(5000) t(i)''')
    if via_settings:
        settings = warehouse / 'lake' / 'publication-settings.json'
        settings.parent.mkdir()
        settings.write_text('{"receipt_memory_limit":"128MB"}')
        manifest = publish(warehouse)
    else:
        manifest = publish(warehouse, receipt_memory_limit='128MB')
    entry = manifest['stores']['history']['tables']['source_receipts']
    assert entry['rows'] == 5000
    path = warehouse / 'lake' / entry['partitions'][0]['path']
    with duckdb.connect() as con:
        assert con.execute('SELECT max(row_group_num_rows) FROM parquet_metadata(?)',
                           [str(path)]).fetchone()[0] <= 2048
    with connect_store(warehouse, 'history', release=manifest['release']) as con:
        assert con.execute('''SELECT count(*) FROM source_receipts
            WHERE json_extract_string(native_parameters,'$.id') = substr(receipt_id,2)
            AND json_extract_string(native_parameters,'$.contract_ids[0]') = repeat('native-contract-',100)
            AND received_at = TIMESTAMP '2026-11-08 00:00:00' ''').fetchone()[0] == 5000
    budgets = {}
    fingerprint = lake.fingerprint

    def record_budget(con, query, columns):
        table = 'receipts' if 'receipt_id' in columns else 'other'
        budgets.setdefault(table, set()).add(con.execute("SELECT current_setting('memory_limit')").fetchone()[0])
        return fingerprint(con, query, columns)

    with duckdb.connect() as budget:
        budget.execute("SET memory_limit='1GB'")
        default = budget.execute("SELECT current_setting('memory_limit')").fetchone()[0]
        budget.execute("SET memory_limit='128MB'")
        receipt_budget = budget.execute("SELECT current_setting('memory_limit')").fetchone()[0]
    monkeypatch.setattr(lake, 'fingerprint', record_budget)
    assert verify(warehouse, manifest['release'])['ok']
    assert budgets == {'receipts': {receipt_budget if via_settings else default}, 'other': {default}}


@pytest.mark.parametrize('budget', ['0GB', '-1GB', 'unlimited', "4GB';SELECT 1", 4])
def test_receipt_memory_budget_validation_has_no_filesystem_effect(tmp_path, budget):
    with pytest.raises(ValueError, match='receipt_memory_limit'):
        publish(tmp_path, receipt_memory_limit=budget)
    assert not (tmp_path / 'lake').exists()


@pytest.mark.parametrize('settings', ['[]', '{"unknown":true}', '{"receipt_memory_limit":"unlimited"}'])
def test_invalid_publication_settings_preserve_existing_files(tmp_path, settings):
    path = tmp_path / 'lake' / 'publication-settings.json'
    path.parent.mkdir()
    path.write_text(settings)
    with pytest.raises(ValueError):
        publish(tmp_path)
    assert list(path.parent.iterdir()) == [path]


@pytest.mark.parametrize('timezone', ['UTC', 'America/New_York'])
@pytest.mark.parametrize('batch_rows', [1, 3])
def test_daily_comparison_range_preserves_timezone_boundaries(timezone, batch_rows):
    from data_providers.lake import exact_mismatch
    with duckdb.connect() as con:
        con.execute(f"SET TimeZone='{timezone}'")
        con.execute('CREATE TABLE a(ts TIMESTAMPTZ, value INTEGER)')
        con.execute("""INSERT INTO a VALUES
            ('2026-03-08 04:59:59+00', 1),
            ('2026-03-08 05:00:00+00', 2),
            ('2026-03-09 03:59:59+00', 3),
            ('2026-03-09 04:00:00+00', 4)""")
        con.execute('CREATE TABLE b AS SELECT * FROM a')
        check = lambda: exact_mismatch(con, 'SELECT * FROM a', 'SELECT * FROM b', time_col='ts', rows=250001,
                                      temporal_batch_rows=batch_rows)
        assert not check()
        for value in range(1, 5):
            con.execute('DELETE FROM b')
            con.execute('INSERT INTO b SELECT * FROM a WHERE value != ?', [value])
            assert check()


def test_unchanged_partitions_skip_row_level_rescan(warehouse, monkeypatch):
    from data_providers import lake
    publish(warehouse)
    calls = []
    real = lake.exact_mismatch

    def spy(*args, **kwargs):
        calls.append(1)
        return real(*args, **kwargs)

    monkeypatch.setattr(lake, "exact_mismatch", spy)
    publish(warehouse)
    assert calls == []


def test_option_daily_publication_reuses_days_and_preserves_null_duplicates(warehouse):
    from data_providers.lake import connect_store
    with duckdb.connect(str(warehouse / STORES['history'])) as con:
        con.execute('CREATE TABLE option_nbbo(source VARCHAR, underlying VARCHAR, interval_ts TIMESTAMPTZ, bid DOUBLE)')
        con.execute("""INSERT INTO option_nbbo VALUES
            ('theta','SPX','2026-03-08 23:59:59+00',1),
            ('theta','SPX','2026-03-09 00:00:00+00',2),
            ('theta','SPX',NULL,3), ('theta','SPX',NULL,3)""")
    first = publish(warehouse)
    a = first['stores']['history']['tables']['option_nbbo']
    assert a['partition_granularity'] == 'utc_day'
    assert {p['day'] for p in a['partitions']} == {'2026-03-08', '2026-03-09', None}
    with duckdb.connect(str(warehouse / STORES['history'])) as con:
        con.execute("UPDATE option_nbbo SET bid=4 WHERE bid=2")
        con.execute("INSERT INTO option_nbbo VALUES ('theta','SPX','2026-03-10 00:00:00+00',5)")
    events = []
    second = publish(warehouse, progress=events.append)
    old = {p['day']: p['path'] for p in a['partitions']}
    new = {p['day']: p['path'] for p in second['stores']['history']['tables']['option_nbbo']['partitions']}
    assert new['2026-03-08'] == old['2026-03-08'] and new[None] == old[None]
    assert new['2026-03-09'] != old['2026-03-09']
    assert verify(warehouse)['ok']
    with connect_store(warehouse, 'history') as con:
        assert con.execute('SELECT count(*),sum(bid) FROM option_nbbo').fetchone() == (5,16)
    assert any(e['table'] == 'option_nbbo' and e['reused'] for e in events)


def test_queued_publication_waits_for_writer_without_exposing_partial_release(warehouse):
    import fcntl
    import threading
    import concurrent.futures
    first = publish(warehouse)
    entered = threading.Event()
    def queued():
        entered.set()
        return publish(warehouse, wait_for_writer=True)
    with (warehouse / 'var/maintenance/writer.lock').open('a') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
            job = pool.submit(queued)
            assert entered.wait(2)
            assert not job.done()
            assert Release(warehouse).id == first['release']
            fcntl.flock(lock, fcntl.LOCK_UN)
            result = job.result(timeout=30)
    assert result['release'] != first['release']
    assert verify(warehouse)['ok']


def test_reader_spill_directories_are_private_and_cleaned():
    import gc
    from pathlib import Path
    from data_providers.lake import configured_connection

    first, second = configured_connection(), configured_connection()
    a = Path(first.execute("select current_setting('temp_directory')").fetchone()[0])
    b = Path(second.execute("select current_setting('temp_directory')").fetchone()[0])
    assert a != b and a.is_dir() and b.is_dir()
    # A connection's cleanup must never touch its peer's scratch blocks.
    (a / 'owned').write_text('first')
    (b / 'owned').write_text('second')
    first.close()
    del first
    gc.collect()
    assert not a.exists() and (b / 'owned').read_text() == 'second'
    second.close()
    del second
    gc.collect()
    assert not b.exists()


def test_daily_files_reused_across_legacy_yearly_release(warehouse, monkeypatch):
    from data_providers import lake
    with duckdb.connect(str(warehouse / STORES['history'])) as con:
        con.execute('CREATE TABLE option_nbbo(source VARCHAR, underlying VARCHAR, interval_ts TIMESTAMPTZ, bid DOUBLE)')
        con.execute("INSERT INTO option_nbbo VALUES ('theta','SPX','2026-01-02 15:00:00+00',1), ('theta','SPX','2026-01-03 15:00:00+00',2)")
    daily = publish(warehouse)
    old = {p['day']: p['path'] for p in daily['stores']['history']['tables']['option_nbbo']['partitions']}
    with monkeypatch.context() as patch:
        patch.setattr(lake, 'DAILY_OPTION_TABLES', frozenset())
        legacy = publish(warehouse)
    assert 'day' not in legacy['stores']['history']['tables']['option_nbbo']['partitions'][0]
    with duckdb.connect(str(warehouse / STORES['history'])) as con:
        con.execute('UPDATE option_nbbo SET bid=3 WHERE bid=2')
    restored = publish(warehouse)
    new = {p['day']: p['path'] for p in restored['stores']['history']['tables']['option_nbbo']['partitions']}
    assert new['2026-01-02'] == old['2026-01-02']
    assert new['2026-01-03'] != old['2026-01-03']
    assert verify(warehouse)['ok']


def test_coalescing_publisher_reuses_advanced_release_without_new_build(warehouse):
    first = publish(warehouse, private=True)
    other = publish(warehouse, private=True)
    before = set((warehouse / 'lake/snapshots').iterdir())
    events = []
    reused = publish(warehouse, private=True, wait_for_writer=True,
                     reuse_if_current_changed=first['release'], progress=events.append)
    assert reused['release'] == other['release']
    assert set((warehouse / 'lake/snapshots').iterdir()) == before
    assert events == [{'phase': 'existing_release_reused', 'release': other['release']}]
    assert verify(warehouse, reused['release'])['ok']


def test_coalescing_private_request_does_not_reuse_public_release(warehouse):
    first = publish(warehouse)
    other = publish(warehouse)
    result = publish(warehouse, private=True, reuse_if_current_changed=first['release'])
    assert result['release'] != other['release']
    assert 'trades' in result['stores']


def test_cn_daily_observations_keep_sources_and_legacy_reads_separate(warehouse):
    from data_providers.data.schema.cn import DDL as CN_DDL

    with duckdb.connect(str(warehouse / STORES['cn'])) as con:
        con.execute(CN_DDL[2])
        con.execute("""INSERT INTO futures_daily VALUES
            ('CFFEX','IF','IF2612','2026-11-13',4900,4910,4890,4900,4903,2,1,'sina_contract')""")
    old_release = publish(warehouse)['release']
    with duckdb.connect(str(warehouse / STORES['cn'])) as con:
        con.execute(FUTURES_DAILY_OBSERVATIONS_DDL)
        con.execute("""INSERT INTO futures_daily_observations VALUES
            ('CFFEX','IF','IF2612','2026-11-13',4900,4910,4890,4905,4903,2,1,
             'cffex_official_daily','exchange-receipt',NULL,'raw_checksum_verified'),
            ('CFFEX','IF','IF2612','2026-11-13',4900,4910,4890,4900,4903,2,1,
             'sina_contract','vendor-receipt',NULL,'raw_checksum_verified')""")
        with pytest.raises(duckdb.ConstraintException):
            con.execute("INSERT INTO futures_daily_observations SELECT * FROM futures_daily_observations LIMIT 1")
    release = publish(warehouse)['release']
    for backend in ('duckdb', 'parquet'):
        client = MarketData(warehouse, backend=backend, release=release if backend == 'parquet' else None)
        legacy, = client.read('cn_daily', venue='CFFEX', symbols=['IF'])
        assert legacy['source'] == 'sina_contract' and legacy['close'] == 4900
        official, = client.read_tagged('cn_futures_daily_observations', source='cffex_official_daily',
                                       venue='CFFEX', symbols=['IF'])
        assert official['close'] == 4905 and official['source_receipt_id'] == 'exchange-receipt'
        assert official['provenance_status'] == 'raw_checksum_verified'
        assert official['available_at'] is None
        assert len(client.read('cn_futures_daily_observations')) == 2
        assert client.read('cn_futures_daily_observations', contract_ids=['IF2612'],
                           source='cffex_official_daily') == [client.read(
                               'cn_futures_daily_observations', source='cffex_official_daily')[0]]
        assert client.read('cn_futures_daily_observations', contract_ids=['IF2701']) == []
        with pytest.raises(ValueError, match='contract_id filter'):
            client.read('cn_daily', contract_ids=['IF2612'])
        with pytest.raises(ValueError, match='known_by'):
            client.read('cn_futures_daily_observations', as_of='2026-11-14T00:00:00+00:00')
    pinned = MarketData(warehouse, release=old_release)
    assert pinned.read('cn_daily')[0]['close'] == 4900
    with pytest.raises(FileNotFoundError):
        pinned.read('cn_futures_daily_observations')


def test_wide_export_preserves_order_and_types_under_memory_budget(warehouse, monkeypatch):
    """A real wide sort must spill without changing the public export contract."""
    from contextlib import contextmanager
    import json

    source = "provider's ? literal"
    with duckdb.connect(str(warehouse / STORES['universe'])) as con:
        con.execute('DELETE FROM prices')
        con.execute('ALTER TABLE prices ADD COLUMN payload JSON')
        con.execute('ALTER TABLE prices ADD COLUMN exact_integer HUGEINT')
        con.execute('ALTER TABLE prices ADD COLUMN raw BLOB')
        con.execute("""INSERT INTO prices
            SELECT lpad((59999-i)::VARCHAR,8,'0'),DATE '2026-01-02',
                   CASE WHEN i%7=0 THEN NULL ELSE i END,i,?,
                   to_json(struct_pack(text := repeat('x',2048), row_id := i)),
                   170141183460469231731687303715884000000::HUGEINT+i,
                   from_hex('00ff7f') FROM range(60000) r(i)""", [source])
    client = MarketData(warehouse, backend='duckdb')
    original = client._connection

    @contextmanager
    def bounded(dataset):
        with original(dataset) as (con, spec):
            con.execute("SET memory_limit='128MB'")
            con.execute('SET threads=1')
            yield con, spec

    monkeypatch.setattr(client, '_connection', bounded)
    from data_providers.data import export_sort
    fallback_calls = []
    original_sort = export_sort.external_ordered_copy

    def observed_sort(*args, **kwargs):
        fallback_calls.append(True)
        return original_sort(*args, **kwargs)

    monkeypatch.setattr(export_sort, 'external_ordered_copy', observed_sort)
    destination = warehouse / 'wide-export'
    manifest = client.export('us_prices', destination, source=source)
    assert fallback_calls == [True]  # Real ordered query exhausted the configured budget.
    assert manifest['rows'] == 60000
    assert manifest['filters'] == {'source': source}
    with duckdb.connect() as con:
        rows = con.execute('SELECT * FROM read_parquet(?)',
                           [str(destination / 'data.parquet')]).fetchall()
    assert [row[0] for row in rows] == [f'{i:08}' for i in range(60000)]
    for row in rows:
        i = 59999-int(row[0])
        assert row[2] == (None if i%7 == 0 else i)
        assert row[4] == source
        assert json.loads(row[5]) == {'text': 'x'*2048, 'row_id': i}
        assert row[6] == str(170141183460469231731687303715884000000+i)
        assert row[7] == bytes.fromhex('00ff7f')
    assert not list(warehouse.glob('.export-*'))
