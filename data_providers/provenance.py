"""Source-labelled observation contract; attribution is not value equivalence."""
import hashlib
import json

CONSISTENCY_TAG = 'cross_source_inconsistent'
COMPARISON_STATUS = 'not_compared'
IV_COLUMNS = frozenset({'iv', 'atm_iv', 'implied_vol', 'implied_volatility', 'iv_value'})

DDL = {
    'data_source_registry': '''CREATE TABLE IF NOT EXISTS data_source_registry (
        datasource_tag VARCHAR PRIMARY KEY, provider VARCHAR NOT NULL,
        feed VARCHAR NOT NULL, method_id VARCHAR NOT NULL,
        description VARCHAR, provenance_status VARCHAR NOT NULL)''',
    'source_receipts': '''CREATE TABLE IF NOT EXISTS source_receipts (
        receipt_id VARCHAR PRIMARY KEY, datasource_tag VARCHAR NOT NULL,
        provider VARCHAR NOT NULL, endpoint VARCHAR, native_parameters JSON,
        raw_path VARCHAR, raw_sha256 VARCHAR, original_receipt_path VARCHAR,
        original_receipt_sha256 VARCHAR, received_at TIMESTAMP,
        provenance_status VARCHAR NOT NULL)''',
    'iv_observations_v2': '''CREATE TABLE IF NOT EXISTS iv_observations_v2 (
        instrument_id VARCHAR NOT NULL, stored_underlying VARCHAR NOT NULL,
        market VARCHAR NOT NULL, venue VARCHAR, day DATE NOT NULL,
        source VARCHAR NOT NULL, datasource_tag VARCHAR NOT NULL,
        method_id VARCHAR NOT NULL, iv_value DOUBLE, underlying_price DOUBLE,
        tenor_days DOUBLE, expiry DATE, quote_time_utc TIMESTAMP,
        underlying_time_utc TIMESTAMP, available_at TIMESTAMP,
        receipt_id VARCHAR, raw_sha256 VARCHAR, ingested_at TIMESTAMP,
        provenance_status VARCHAR NOT NULL,
        consistency_tag VARCHAR NOT NULL DEFAULT 'cross_source_inconsistent',
        comparison_status VARCHAR NOT NULL DEFAULT 'not_compared',
        PRIMARY KEY(instrument_id,day,datasource_tag,method_id),
        CHECK(source=datasource_tag), CHECK(length(datasource_tag)>0),
        CHECK(comparison_status='not_compared'))''',
}


def ensure(con):
    """Explicit writer-only migration. Reading/importing never initializes stores."""
    for ddl in DDL.values():
        con.execute(ddl)


def source_descriptor(store, table, columns):
    column = next((name for name in ('datasource_tag', 'source', 'broker')
                   if name in columns), None)
    receipt_column = next((name for name in ('receipt_id', 'receipt_sha256',
                                             'source_receipt', 'receipt_reference',
                                             'receipt_path', 'receipt', 'evidence_reference')
                           if name in columns and not
                           (table == 'option_contract_history' and name == 'receipt_sha256')), None)
    # Contract producers have used both raw digests and indexed receipt IDs
    # here. Resolve against checksum-backed source_receipts before labelling it.
    return {'tag_column': column,
            'fallback_tag': f'legacy_unverified:{store}.{table}',
            'receipt_column': receipt_column,
            'unattributed_legacy_status': 'legacy_unverified',
            'iv_consistency_tag': CONSISTENCY_TAG if IV_COLUMNS.intersection(columns) else None,
            'comparison_status': COMPARISON_STATUS}


def tag_row(row, *, descriptor, release=None):
    """Return a labelled copy, preserving every original native value."""
    result = dict(row)
    source = row.get('datasource_tag') or row.get(descriptor['tag_column'])
    result['datasource_tag'] = source or descriptor['fallback_tag']
    result['provenance_status'] = (row.get('provenance_status') or
                                   ('recorded_source_unlinked' if source else 'legacy_unverified'))
    result['source_receipt_id'] = row.get(descriptor['receipt_column'])
    result['source_receipt_reference'] = row.get(descriptor['receipt_column'])
    result['source_receipt_reference_column'] = descriptor['receipt_column']
    result['storage_release'] = release
    if descriptor['iv_consistency_tag']:
        result['consistency_tag'] = CONSISTENCY_TAG
        result['comparison_status'] = COMPARISON_STATUS
    return result


def indexed_receipt_references(con, rows):
    """Recognize stored receipt IDs backed by the same source and checksum index."""
    receipt_ids = sorted({row['receipt_id'] for row in rows
                          if row.get('receipt_id') and not row.get('provenance_status')})
    if not receipt_ids or ('source_receipts',) not in con.execute('SHOW TABLES').fetchall():
        return set()
    return set(con.execute("""SELECT datasource_tag,receipt_id FROM source_receipts
        WHERE receipt_id=ANY(?) AND provenance_status='raw_checksum_verified'
          AND regexp_full_match(raw_sha256,'[0-9a-f]{64}')
          AND regexp_full_match(original_receipt_sha256,'[0-9a-f]{64}')
          AND length(raw_path)>0 AND length(original_receipt_path)>0""", [receipt_ids]).fetchall())


EXPLICIT_RECEIPT_CONTRACT_COLUMNS = {
    'us_futures_products': 'product_code',
    'us_futures_contracts': 'contract_id',
    'us_futures_daily': 'contract_id',
    'us_futures_option_daily': 'contract_id',
    'us_futures_option_settlements': 'contract_id',
    'cn_option_bars': 'contract',
    'cn_option_flow': 'underlying',
    'cn_daily': 'contract',
    'us_daily': 'symbol',
    'us_option_contract_history': 'contract_id',
}

EXPLICIT_RECEIPT_ID_PARAMETERS = {
    'us_daily': 'instrument_ids',
    'us_futures_products': 'product_ids',
    'cn_option_flow': 'underlying_ids',
}


def receipt_membership_identity(dataset, row):
    """Keep product-code collisions separate by their native trading venue."""
    column = EXPLICIT_RECEIPT_CONTRACT_COLUMNS.get(dataset)
    value = row.get(column)
    if dataset in ('us_futures_products', 'cn_daily'):
        venue = row.get('venue')
        if not isinstance(venue, str) or not venue or not isinstance(value, str) or not value:
            return None
        return venue + ':' + value
    return value


def receipt_membership_day(dataset, row):
    """Use a native contract as-of date without treating retrieval as its date."""
    if dataset == 'us_option_contract_history':
        from datetime import date, datetime
        day = row.get('session_date')
        if isinstance(day, date) and not isinstance(day, datetime):
            return day.isoformat()
        if isinstance(day, str):
            try:
                return day if date.fromisoformat(day).isoformat() == day else None
            except ValueError:
                pass
        return None
    if dataset == 'us_futures_contracts':
        details = row.get('details')
        try:
            details = json.loads(details) if isinstance(details, str) else details
            day = details['native']['date']
            from datetime import date
            if not isinstance(day, str) or date.fromisoformat(day).isoformat() != day:
                return None
            return day
        except (KeyError, TypeError, ValueError):
            return None
    return str(row.get('day')) if row.get('day') is not None else None


def explicit_contract_receipts(con, dataset, rows):
    """Resolve producer-declared instrument membership from source and date."""
    contract_column = EXPLICIT_RECEIPT_CONTRACT_COLUMNS.get(dataset)
    if not contract_column or not rows:
        return {}
    if ('source_receipts',) not in con.execute('SHOW TABLES').fetchall():
        return {}
    sources = sorted({r['source'] for r in rows if r.get('source')})
    days = sorted({day for r in rows if (day := receipt_membership_day(dataset, r))})
    if not sources or not days:
        return {}
    # One receipt can explicitly enumerate the dates of a single contract.
    grouped_archive_days = dataset in ('cn_daily', 'cn_option_bars', 'us_futures_daily', 'us_futures_option_daily',
                                      'us_option_contract_history')
    receipt_datasets = [dataset]
    contract_raw = None
    receipt_candidates = 'source_receipts'
    candidate_parameters = []
    if dataset == 'us_option_contract_history':
        receipt_datasets.append('option_contract_history')
        contract_raw = {(r.get('source'), receipt_membership_day(dataset, r),
                         receipt_membership_identity(dataset, r)): r.get('receipt_sha256')
                        for r in rows}
        digests = sorted({value for value in contract_raw.values() if isinstance(value, str)})
        # Contract history only links memberships backed by a matching raw
        # digest. Restrict the scan before parsing large unrelated receipt JSON.
        receipt_candidates = 'candidates'
        candidate_parameters = [sources, digests]
    prefix = '''WITH candidates AS MATERIALIZED (
        SELECT * FROM source_receipts WHERE datasource_tag=ANY(?) AND raw_sha256=ANY(?)
    )''' if candidate_parameters else ''
    records = con.execute(f'''{prefix} SELECT receipt_id,datasource_tag,native_parameters,raw_sha256
        FROM {receipt_candidates} WHERE datasource_tag=ANY(?)
        AND json_extract_string(native_parameters,'$.dataset')=ANY(?)
        AND (json_extract_string(native_parameters,'$.day')=ANY(?)
            OR (? AND list_has_any(try_cast(json_extract(native_parameters,'$.days') AS VARCHAR[]),?)))
        AND provenance_status='raw_checksum_verified'
        AND regexp_full_match(raw_sha256,'[0-9a-f]{{64}}')
        AND regexp_full_match(original_receipt_sha256,'[0-9a-f]{{64}}')
        AND length(raw_path)>0 AND length(original_receipt_path)>0''',
                          [*candidate_parameters, sources, receipt_datasets, days, grouped_archive_days, days]).fetchall()
    wanted = {(r.get('source'), receipt_membership_day(dataset, r), receipt_membership_identity(dataset, r))
              for r in rows}
    direct = {}
    if contract_raw is not None:
        source_markers = ','.join('?' for _ in sources)
        indexed = con.execute(f'''SELECT receipt_id,datasource_tag,native_parameters
            FROM source_receipts WHERE datasource_tag IN ({source_markers}) AND receipt_id=ANY(?)
            AND provenance_status='raw_checksum_verified'
            AND regexp_full_match(raw_sha256,'[0-9a-f]{{64}}')
            AND regexp_full_match(original_receipt_sha256,'[0-9a-f]{{64}}')
            AND length(raw_path)>0 AND length(original_receipt_path)>0''', [*sources, digests]).fetchall()
        keys_by_digest = {}
        for key, stored in contract_raw.items():
            keys_by_digest.setdefault(stored, []).append(key)
        for receipt_id, source, parameters in indexed:
            params = json.loads(parameters)
            if not isinstance(params, dict):
                continue
            for key in keys_by_digest.get(receipt_id, ()):
                if key[0] != source or key[1] is None:
                    continue
                if params.get('dataset', dataset) not in receipt_datasets:
                    continue
                if any(params[name] != key[1] for name in ('day', 'as_of') if name in params):
                    continue
                if 'contract_ids' in params and (not isinstance(params['contract_ids'], list)
                                                 or key[2] not in params['contract_ids']):
                    continue
                # A stored, verified receipt ID is an explicit producer foreign
                # key. Membership inference cannot override that exact link.
                direct[key] = receipt_id
    matches = {}
    for receipt_id, source, parameters, raw_sha in records:
        params = json.loads(parameters)
        ids = params.get(EXPLICIT_RECEIPT_ID_PARAMETERS.get(dataset, 'contract_ids'))
        if not isinstance(ids, list) or not all(isinstance(x, str) for x in ids):
            continue
        membership_days = [params.get('day')]
        if grouped_archive_days and 'days' in params:
            membership_days = params['days']
            if ('day' in params or not isinstance(membership_days, list)
                    or not all(isinstance(day, str) for day in membership_days)):
                continue
            if dataset in ('cn_daily', 'cn_option_bars'):
                if len(ids) != 1:
                    continue
            elif dataset == 'us_option_contract_history':
                if len(ids) != 1 or len(membership_days) != 1:
                    continue
            # A dated settlement report can cover several explicit contract IDs.
            elif len(ids) != 1 and (len(membership_days) != 1 or
                                    params.get('settlement_day') != membership_days[0]):
                continue
        for contract_id in ids:
            for day in membership_days:
                key = (source, day, contract_id)
                if key in wanted and (contract_raw is None or contract_raw.get(key) == raw_sha):
                    matches.setdefault(key, set()).add(receipt_id)
    # Multiple receipts are ambiguous, even when they share a date and source.
    return {**{key: next(iter(ids)) for key, ids in matches.items() if len(ids) == 1}, **direct}


def receipt_envelope(*, datasource_tag, provider, receipt_path, raw_path=None,
                     endpoint=None, parameters=None, received_at=None):
    """Index immutable evidence without rewriting original receipts or raw bytes."""
    from pathlib import Path
    if not datasource_tag or not provider:
        raise ValueError('Datasource tag and provider are mandatory')
    receipt_path = Path(receipt_path)
    receipt_sha = hashlib.sha256(receipt_path.read_bytes()).hexdigest()
    raw_sha = hashlib.sha256(Path(raw_path).read_bytes()).hexdigest() if raw_path else None
    key = hashlib.sha256(json.dumps([datasource_tag, receipt_sha, raw_sha]).encode()).hexdigest()
    return dict(receipt_id=key, datasource_tag=datasource_tag, provider=provider,
                endpoint=endpoint, native_parameters=json.dumps(parameters or {}, sort_keys=True),
                raw_path=str(raw_path) if raw_path else None, raw_sha256=raw_sha,
                original_receipt_path=str(receipt_path), original_receipt_sha256=receipt_sha,
                received_at=received_at, provenance_status='raw_checksum_verified' if raw_sha
                else 'receipt_only_raw_unavailable')
