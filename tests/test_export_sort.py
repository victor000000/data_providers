"""Ordering and lossless format controls for the bounded external merge."""
import duckdb
import pytest

from data_providers.data.export_sort import external_ordered_copy
from data_providers.lake import literal


@pytest.mark.parametrize('direction', ['ASC', 'DESC'])
@pytest.mark.parametrize('format', ['csv', 'parquet'])
def test_external_order_matches_sql_with_nulls_and_limit(tmp_path, direction, format):
    with duckdb.connect() as con:
        con.execute("SET memory_limit='128MB'")
        con.execute('SET threads=1')
        con.execute(f"SET default_order='{direction}'")
        con.execute("SET default_null_order='NULLS_FIRST'")
        query = """SELECT CASE WHEN i%7=0 THEN NULL ELSE i%5-2 END k,
            -(i::HUGEINT)*100000000000000000000::HUGEINT h,
            CASE WHEN i%11=0 THEN NULL ELSE '汉字? quoted '' text' END txt,
            from_hex('00ff7f') b,(i-10000)::DECIMAL(20,4) amount
            FROM range(20000) r(i) WHERE i>=?"""
        schema = [dict(name=r[0], type=r[1]) for r in
                  con.execute('DESCRIBE ('+query+')', [0]).fetchall()]
        expected = con.execute(query+' ORDER BY ALL LIMIT 73', [0]).fetchall()
        output = tmp_path / ('data.'+format)
        external_ordered_copy(con, query, [0], schema, output, format=format, limit=73)
        reader = 'read_parquet' if format == 'parquet' else 'read_csv_auto'
        # Prevent CSV inference from first converting a 128-bit integer to DOUBLE.
        options = ', all_varchar=true' if format == 'csv' else ''
        projection = ','.join('CAST("'+s['name']+'" AS '+s['type']+')' for s in schema)
        actual = con.execute(f'SELECT {projection} FROM {reader}({literal(output)}{options})').fetchall()
        assert actual == expected
        assert not list(tmp_path.glob('ordered-*'))
