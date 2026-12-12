import csv
from io import StringIO
from zipfile import ZipFile

import duckdb
import pytest

from data_providers import MarketData, lake
from data_providers.data.schema.cn import DDL as CN_DDL
from data_providers.jobs.history import recover_cffex_futures_observations as job
from data_providers.provenance import ensure, receipt_envelope
from data_providers.providers.cffex_history import FIELDS, futures_daily


def csv_report(rows):
    stream = StringIO()
    writer = csv.writer(stream)
    writer.writerow(('合约代码', *FIELDS))
    writer.writerows(rows)
    return stream.getvalue().encode('gb18030')


def test_csv_missing_native_prices_zero_volume_and_duplicates():
    report = csv_report([
        ('IF2612', '', '', '', 4905, 4903, 2, 1),
        ('TF2612', '', '', '', 98.4, 98.4, 0, 0),
        ('HO2612-C-2500', '', '', '', 10, 10, 0, 0),
        ('小计', '', '', '', '', '', '', ''),
    ])
    rows = futures_daily(report, '2026-11-13')
    assert len(rows) == 2
    assert rows[0][4:7] == (None, None, None) and rows[0][9] == 2
    assert rows[1][9:11] == (0, 0)
    with pytest.raises(ValueError, match='duplicated'):
        futures_daily(csv_report([('IF2612', 4900, 4910, 4890, 4905, 4903, 2, 1)] * 2),
                      '2026-11-13')


def test_xml_matches_csv_and_checks_source_day():
    fields = dict(tradingday='20261113', instrumentid='IF2612', openprice='4900',
                  highestprice='4910', lowestprice='4890', closeprice='4905',
                  settlementprice='4903', volume='2', openinterest='1')
    xml = ('<dailydatas><dailydata>' + ''.join(f'<{k}>{v}</{k}>' for k, v in fields.items())
           + '</dailydata></dailydatas>').encode()
    expected = futures_daily(csv_report([('IF2612', 4900, 4910, 4890, 4905, 4903, 2, 1)]), '2026-11-13')
    assert futures_daily(xml, '2026-11-13') == expected
    with pytest.raises(ValueError, match='trading day'):
        futures_daily(xml, '2026-11-12')
    with pytest.raises(ValueError, match='XML report'):
        futures_daily(b'<html>Unavailable</html>', '2026-11-13')


def test_retained_import_is_idempotent_and_detects_changed_input(tmp_path):
    for store, filename in lake.STORES.items():
        if store != 'trades':
            (tmp_path / filename).parent.mkdir(parents=True, exist_ok=True)
            with duckdb.connect(str(tmp_path / filename)) as con:
                con.execute('CREATE TABLE placeholder(id INTEGER)')
    raw, note = tmp_path / 'report.zip', tmp_path / 'receipt.json'
    with ZipFile(raw, 'w') as archive:
        archive.writestr('20261113_1.csv', csv_report([('IF2612', 4900, 4910, 4890, 4905, 4903, 2, 1)]))
    note.write_text('{}')
    receipt = receipt_envelope(datasource_tag='cffex_official_daily', provider='CFFEX',
        raw_path=raw, receipt_path=note, parameters=dict(dataset='cn_daily', day='2026-11-13',
            archive_member='20261113_1.csv', contract_ids=['CFFEX:IF2612']))
    with duckdb.connect(str(tmp_path / lake.STORES['cn'])) as con:
        ensure(con)
        con.execute(CN_DDL[2])
        con.execute("""INSERT INTO futures_daily VALUES
            ('CFFEX','IF','IF2612','2026-11-13',4900,4910,4890,4900,4903,2,1,'sina_contract')""")
        con.execute('INSERT INTO source_receipts VALUES (?,?,?,?,?,?,?,?,?,?,?)', list(receipt.values()))
    first = lake.publish(tmp_path)['release']
    rows, receipts = job.collect(tmp_path, first)
    assert len(rows) == len(receipts) == 1 and rows[0][7] == 4905
    result = job.run(tmp_path, tmp_path / 'recovery', publish=True)
    assert result['sdk'] == {'duckdb': 1, 'parquet': 1}
    release = result['release']
    assert job.run(tmp_path, tmp_path / 'recovery', publish=True)['release'] == release
    assert MarketData(tmp_path).read('cn_daily')[0]['close'] == 4900
    raw.write_bytes(b'changed original')
    with pytest.raises(ValueError, match='Changed CFFEX input'):
        job.run(tmp_path, tmp_path / 'recovery', publish=True)
    assert lake.current(tmp_path).id == release
