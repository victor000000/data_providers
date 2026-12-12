"""Session, source, contract and raw digest must all agree before linkage."""
from datetime import date
import json
import duckdb
from data_providers.provenance import (
    ensure, explicit_contract_receipts, receipt_membership_day, source_descriptor, tag_row,
)


def test_contract_history_membership_requires_session_source_identity_and_raw():
    dataset = 'us_option_contract_history'
    rows = [dict(source='native', contract_id=k, session_date=date(2026, 11, 6),
                 receipt_sha256='a'*64) for k in 'ABCDEFGHIJK']
    rows[9]['receipt_sha256'] = None
    rows[10]['session_date'] = None
    rows[10]['retrieved_at'] = '2026-11-06'
    with duckdb.connect() as c:
        ensure(c)
        def add(rid, ids, *, source='native', day='2026-11-06', kind=dataset, raw='a'*64):
            c.execute('INSERT INTO source_receipts VALUES (?,?,?, ?,?,?,?, ?,?,NULL,?)',
                      [rid, source, 'native', 'endpoint',
                       json.dumps(dict(dataset=kind, day=day, contract_ids=ids)),
                       'raw', raw, 'receipt', 'b'*64, 'raw_checksum_verified'])
        add('one', ['A'])
        add('wrong_source', ['C'], source='other')
        add('wrong_day', ['D'], day='2026-11-05')
        add('two1', ['E'])
        add('two2', ['E'])
        add('wrong_dataset', ['F'], kind='other')
        add('no_raw', ['G'], raw=None)
        add('malformed', 'H')
        add('different_raw', ['I'], raw='c'*64)
        add('unknown_raw', ['J'])
        add('retrieval_is_not_session', ['K'])
        assert explicit_contract_receipts(c, dataset, rows) == {
            ('native', '2026-11-06', 'A'): 'one'}


def test_contract_raw_digest_does_not_invent_receipt_link():
    row = dict(source='native', receipt_sha256='a'*64)
    tagged = tag_row(row, descriptor=source_descriptor('history', 'option_contract_history', row))
    assert tagged['receipt_sha256'] == row['receipt_sha256']
    assert tagged['source_receipt_reference'] is None
    assert tagged['provenance_status'] == 'recorded_source_unlinked'
    for invalid in [None, '20261106', '2026-11-06T12:00:00', 'bad']:
        assert receipt_membership_day('us_option_contract_history',
                                      dict(session_date=invalid, retrieved_at='2026-11-06')) is None


def test_single_observation_day_receipt_links_current_contract_metadata():
    dataset = 'us_option_contract_history'
    rows = [dict(source='native', contract_id=key, session_date=date(2026, 11, 14),
                 receipt_sha256='a'*64) for key in ('A', 'B')]
    with duckdb.connect() as con:
        ensure(con)
        for receipt, ids, days in (
            ('one', ['A'], ['2026-11-14']),
            ('multiple', ['B'], ['2026-11-13', '2026-11-14']),
        ):
            params = json.dumps(dict(dataset='option_contract_history', contract_ids=ids, days=days))
            con.execute('INSERT INTO source_receipts VALUES (?,?,?,?,?,?,?,?,?,NULL,?)',
                        [receipt, 'native', 'ibkr', 'endpoint', params, 'raw', 'a'*64,
                         'receipt', 'b'*64, 'raw_checksum_verified'])
        assert explicit_contract_receipts(con, dataset, rows) == {('native', '2026-11-14', 'A'): 'one'}


def test_contract_stored_receipt_ids_require_verified_source_and_consistent_scope():
    dataset = 'us_option_contract_history'
    ids = {letter: letter.lower()*64 for letter in 'ABCDEFGH'}
    rows = [dict(source='native', contract_id=k, session_date=date(2026, 11, 6),
                 receipt_sha256=rid) for k, rid in ids.items()]
    with duckdb.connect() as c:
        ensure(c)
        for letter, params, source, raw in [
            ('A', {'as_of': '2026-11-06'}, 'native', 'f'*64),
            ('B', {}, 'other', 'f'*64),
            ('C', {}, 'native', None),
            ('D', {'as_of': '2026-11-05'}, 'native', 'f'*64),
            ('E', {'contract_ids': ['other']}, 'native', 'f'*64),
            ('F', {'dataset': 'other'}, 'native', 'f'*64),
            ('G', ['malformed'], 'native', 'f'*64),
        ]:
            c.execute('INSERT INTO source_receipts VALUES (?,?,?, ?,?,?,?, ?,?,NULL,?)',
                      [ids[letter], source, 'native', 'endpoint', json.dumps(params),
                       'raw', raw, 'original', 'b'*64, 'raw_checksum_verified'])
        assert explicit_contract_receipts(c, dataset, rows) == {
            ('native', '2026-11-06', 'A'): ids['A']}


def test_stored_verified_foreign_key_precedes_inferred_membership():
    dataset = 'us_option_contract_history'
    rid = 'a'*64
    row = dict(source='native',contract_id='A',session_date=date(2026,11,6),receipt_sha256=rid)
    with duckdb.connect() as c:
        ensure(c)
        for key, params, raw in [(rid, {'as_of':'2026-11-06'}, 'b'*64),
                                ('inferred',dict(dataset=dataset,day='2026-11-06',contract_ids=['A']),rid)]:
            c.execute('INSERT INTO source_receipts VALUES (?,?,?, ?,?,?,?, ?,?,NULL,?)',
                      [key,'native','native','endpoint',json.dumps(params),'raw',raw,
                       'original','c'*64,'raw_checksum_verified'])
        assert explicit_contract_receipts(c,dataset,[row]) == {('native','2026-11-06','A'):rid}
