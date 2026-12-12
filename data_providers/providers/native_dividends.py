"""Pure validation/normalization for a bounded native Massive dividend response."""
from datetime import date
import hashlib
import json
import math
import re

SOURCE = 'massive_cash_dividends_native_v1'


def validate(document, item):
    """Require exact ticker/range and one complete page; never fetch a next URL."""
    if document.get('status') != 'OK' or not isinstance(document.get('results'), list):
        raise ValueError('Unsuccessful dividend response')
    if document.get('next_url'):
        raise ValueError('Frozen single-page allocation is incomplete')
    params = item['params']
    first = date.fromisoformat(params['ex_dividend_date.gte'])
    last = date.fromisoformat(params['ex_dividend_date.lte'])
    seen = set()
    for row in document['results']:
        if row.get('ticker') != item['native_ticker']:
            raise ValueError('Dividend ticker mismatch')
        day = date.fromisoformat(row['ex_dividend_date'])
        if not first <= day <= last:
            raise ValueError('Dividend outside frozen range')
        for field in ('declaration_date', 'record_date', 'pay_date'):
            if row.get(field) is not None:
                date.fromisoformat(row[field])
        for field in ('cash_amount', 'split_adjusted_cash_amount', 'historical_adjustment_factor'):
            value = row.get(field)
            if value is not None and (type(value) not in (int, float) or not math.isfinite(value)):
                raise ValueError('Invalid native dividend number')
        currency = row.get('currency')
        if currency is not None and (not isinstance(currency, str) or not re.fullmatch('[A-Z]{3}', currency)):
            raise ValueError('Invalid native currency')
        frequency = row.get('frequency')
        if frequency is not None and (type(frequency) is not int or frequency < 0):
            raise ValueError('Invalid native frequency')
        native_id = row.get('id')
        if native_id is not None and (not isinstance(native_id, str) or not native_id):
            raise ValueError('Invalid native event ID')
        key = native_id or json.dumps(row, sort_keys=True, allow_nan=False)
        if key in seen:
            raise ValueError('Duplicate native dividend')
        seen.add(key)
    return document['results']


def normalize(row, *, canonical, receipt_id, raw_sha256, retrieved_at):
    """Preserve original/current-share amounts and unknown clocks separately."""
    native = json.dumps(row, sort_keys=True, allow_nan=False)
    observation_id = hashlib.sha256(native.encode()).hexdigest()
    return (SOURCE, observation_id, row.get('id'), canonical, row['ticker'],
            row['ex_dividend_date'], row.get('declaration_date'), row.get('record_date'),
            row.get('pay_date'), row.get('cash_amount'), row.get('split_adjusted_cash_amount'),
            row.get('currency'), row.get('frequency'), row.get('distribution_type'),
            row.get('historical_adjustment_factor'), None, None, retrieved_at,
            receipt_id, raw_sha256, 'currency_per_original_share_as_reported',
            'currency_per_current_share_as_reported_at_retrieval', native)
