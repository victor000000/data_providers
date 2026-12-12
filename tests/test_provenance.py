from datetime import date

import duckdb
import pytest

from data_providers.provenance import (
    ensure, explicit_contract_receipts, receipt_envelope, source_descriptor, tag_row,
)


def test_unknown_legacy_is_explicit_and_source_iv_is_not_compared():
    original = {'day': date(2026, 10, 29), 'atm_iv': .3, 'source': 'ibkr_tws30d'}
    descriptor = source_descriptor('history', 'iv_history', list(original))
    tagged = tag_row(original, descriptor=descriptor, release='pinned')
    assert tagged['datasource_tag'] == 'ibkr_tws30d'
    assert tagged['consistency_tag'] == 'cross_source_inconsistent'
    assert tagged['comparison_status'] == 'not_compared'
    assert tagged['provenance_status'] == 'recorded_source_unlinked'
    assert 'datasource_tag' not in original
    unknown = tag_row({'price': 1}, descriptor=source_descriptor('universe', 'prices', ['price']))
    assert unknown['datasource_tag'] == 'legacy_unverified:universe.prices'


def test_new_iv_cannot_lose_source_or_claim_comparison():
    with duckdb.connect() as con:
        ensure(con)
        for source in ['', None]:
            with pytest.raises(duckdb.ConstraintException):
                con.execute('''INSERT INTO iv_observations_v2
                    (instrument_id,stored_underlying,market,day,source,datasource_tag,
                     method_id,provenance_status) VALUES ('SPY','SPY','US','2026-10-29',?,?,
                     'vendor_v1','raw_checksum_verified')''', [source, source])


def test_raw_envelope_requires_source_and_keeps_checksums(tmp_path):
    receipt = tmp_path / 'receipt.json'
    raw = tmp_path / 'raw.csv'
    receipt.write_text('{}')
    raw.write_text('native bytes')
    with pytest.raises(ValueError):
        receipt_envelope(datasource_tag='', provider='vendor', receipt_path=receipt)
    item = receipt_envelope(datasource_tag='vendor.feed.v1', provider='vendor',
                            receipt_path=receipt, raw_path=raw)
    assert len(item['raw_sha256']) == 64
    assert len(item['original_receipt_sha256']) == 64
    assert raw.read_text() == 'native bytes'


@pytest.mark.parametrize('reference_column', ['receipt_reference', 'evidence_reference'])
def test_native_receipt_reference_survives_tagging(reference_column):
    row = {'price': 1, 'source': 'exchange_native', reference_column: '/raw/native.json'}
    tagged = tag_row(row, descriptor=source_descriptor('cn', 'daily', list(row)))
    assert tagged['source_receipt_reference'] == '/raw/native.json'
    assert tagged['source_receipt_reference_column'] == reference_column


def test_cn_etf_option_flow_receipt_matches_dated_underlying_ids(tmp_path):
    raw, note = tmp_path / 'stats.json', tmp_path / 'request.json'
    raw.write_text('{"result":[]}')
    note.write_text('{}')
    dataset = 'cn_option_flow'
    source = 'sse_official_etf_option_daily_totals'
    day = '2026-11-13'
    securities = ['CN:SSE:ETF:510050', 'CN:SSE:ETF:510300']
    envelope = receipt_envelope(
        datasource_tag=source, provider='SSE', receipt_path=note, raw_path=raw,
        parameters={'dataset': dataset, 'day': day, 'underlying_ids': securities},
    )
    rows = [{'source': source, 'day': day, 'underlying': security}
            for security in (*securities, 'CN:SZSE:ETF:510050', 'CN:SSE:ETF:510500')]
    rows.append({**rows[0], 'day': '2026-11-12'})
    with duckdb.connect() as con:
        ensure(con)
        con.execute('INSERT INTO source_receipts VALUES (?,?,?,?,?,?,?,?,?,?,?)', list(envelope.values()))
        assert explicit_contract_receipts(con, dataset, rows) == {
            (source, day, security): envelope['receipt_id'] for security in securities
        }


@pytest.mark.parametrize(
    ('dates', 'contract_ids', 'settlement_day', 'expected_count'),
    [
        (['2026-11-10'], ['CBOT:ZCZ6', 'CBOT:ZWZ6'], '2026-11-10', 2),
        (['2026-11-10'], ['CBOT:ZCZ6', 'CBOT:ZWZ6'], '2026-11-09', 0),
        (['2026-11-09', '2026-11-10'], ['CBOT:ZCZ6'], None, 2),
        (['2026-11-09', '2026-11-10'], ['CBOT:ZCZ6', 'CBOT:ZWZ6'], '2026-11-10', 0),
    ],
)
def test_futures_receipt_can_group_one_axis(tmp_path, dates, contract_ids, settlement_day, expected_count):
    receipt, raw = tmp_path / 'receipt.json', tmp_path / 'raw.pdf'
    receipt.write_text('{}')
    raw.write_bytes(b'retained report')
    dataset, source = 'us_futures_daily', 'usda_ams_settlement'
    envelope = receipt_envelope(
        datasource_tag=source, provider='usda_ams', receipt_path=receipt, raw_path=raw,
        parameters={'dataset': dataset, 'days': dates, 'contract_ids': contract_ids,
                    'settlement_day': settlement_day},
    )
    candidates = [
        {'source': source, 'day': day, 'contract_id': identity}
        for day in dates for identity in [*contract_ids, 'CBOT:ZSX6']
    ]
    with duckdb.connect() as con:
        ensure(con)
        con.execute('INSERT INTO source_receipts VALUES (?,?,?,?,?,?,?,?,?,?,?)', list(envelope.values()))
        linked = explicit_contract_receipts(con, dataset, candidates)
    assert linked == (
        {(source, day, identity): envelope['receipt_id'] for day in dates for identity in contract_ids}
        if expected_count else {}
    )


@pytest.mark.parametrize(('dataset', 'contract_ids', 'row_identity'), [
    ('cn_daily', ['DCE:P2701'], {'venue': 'DCE', 'contract': 'P2701'}),
    ('cn_option_bars', ['p2701C8000'], {'venue': 'DCE', 'contract': 'p2701C8000'}),
])
def test_cn_archive_links_only_explicit_contract_and_dates(tmp_path, dataset, contract_ids, row_identity):
    raw = tmp_path / 'raw.jsonp'
    raw.write_text('retained futures history')
    days = ['2026-10-14', '2026-10-16']
    matches = {}
    with duckdb.connect() as con:
        ensure(con)
        for name, ids in (
            ('valid', contract_ids),
            ('ambiguous_membership', [*contract_ids, 'other-contract']),
        ):
            receipt = tmp_path / f'{name}.json'
            receipt.write_text(name)
            envelope = receipt_envelope(
                datasource_tag='sina_contract', provider='Sina', receipt_path=receipt,
                raw_path=raw, parameters={'dataset': dataset, 'days': days, 'contract_ids': ids},
            )
            if name == 'valid':
                matches = {('sina_contract', day, contract_ids[0]): envelope['receipt_id'] for day in days}
            con.execute('INSERT INTO source_receipts VALUES (?,?,?,?,?,?,?,?,?,?,?)', list(envelope.values()))
        rows = [{'source': 'sina_contract', **row_identity, 'day': day} for day in [*days, '2026-10-15']]
        rows.append({**rows[0], 'contract': 'other-contract'})
        if dataset == 'cn_daily':
            rows.append({**rows[0], 'venue': 'GFEX'})
        assert explicit_contract_receipts(con, dataset, rows) == matches
