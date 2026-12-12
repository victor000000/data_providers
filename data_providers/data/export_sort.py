"""Disk-backed ordered export for wide results exceeding DuckDB's query budget."""
import heapq
import tempfile
from pathlib import Path


def write_copy(con, query, params, output, *, format):
    from data_providers.lake import literal

    options = ('FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE 2048'
               if format == 'parquet' else 'FORMAT CSV, HEADER true')
    con.execute(f'COPY ({query}) TO {literal(output)} ({options})', params)


def external_ordered_copy(con, query, params, schema, output, *, format, limit=None):
    """Use bounded sorted runs; only binary sort keys enter the Python merge heap.

    Payload stays in DuckDB/Parquet throughout, preserving decimal, binary, JSON
    and 128-bit integer values without a Python serialization round trip.
    """
    from data_providers.client import identifier
    from data_providers.lake import literal

    width = 2048
    key = '__dp_sort_key'
    physical = [f'c{i}' for i in range(len(schema))]
    stored = physical + [key]
    columns = ','.join(map(identifier, stored))
    direction, null_order = con.execute(
        "SELECT current_setting('default_order'),current_setting('default_null_order')").fetchone()
    direction = direction.upper()
    null_order = null_order.upper()
    if null_order in {'NULLS_FIRST', 'NULLS_LAST'}:
        nulls = null_order.replace('_', ' ')
    elif null_order == 'NULLS_FIRST_ON_ASC_LAST_ON_DESC':
        nulls = 'NULLS FIRST' if direction == 'ASC' else 'NULLS LAST'
    elif null_order == 'NULLS_LAST_ON_ASC_FIRST_ON_DESC':
        nulls = 'NULLS LAST' if direction == 'ASC' else 'NULLS FIRST'
    else:
        raise ValueError(f'Unsupported export NULL ordering: {null_order}')
    order = f'{direction} {nulls}'
    values = [f'input.{identifier(c["name"])}' for c in schema]
    projection = ','.join(
        f'CAST({value} AS VARCHAR) AS {identifier(name)}'
        if c['type'] in {'HUGEINT', 'UHUGEINT'} else f'{value} AS {identifier(name)}'
        for value, name, c in zip(values, physical, schema))
    sort_args = ','.join(f'{value},{literal(order)}' for value in values)
    con.execute('SET threads=1')
    con.execute('SET preserve_insertion_order=true')
    con.execute('SET partitioned_write_max_open_files=1')
    con.execute('SET partitioned_write_flush_threshold=2048')

    def copy_parquet(sql, path, bindings=None):
        con.execute(f'COPY ({sql}) TO {literal(path)} '
                    '(FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE 2048)', bindings or [])

    def keys(path):
        # Materialize only encoded keys as a sequential text stream. Paging
        # virtual row numbers repeatedly reopens and scans growing merge files.
        # Hex is newline-safe; payload never enters Python or this sidecar.
        sidecar = path.with_suffix('.keys')
        con.execute(f'COPY (SELECT hex({identifier(key)}) FROM read_parquet('
                    f'{literal(path)},hive_partitioning=false)) TO {literal(sidecar)} '
                    '(FORMAT CSV, HEADER false)')
        try:
            with sidecar.open('r', encoding='ascii') as handle:
                for index, line in enumerate(handle):
                    yield bytes.fromhex(line.rstrip('\n')), index
        finally:
            sidecar.unlink(missing_ok=True)

    with tempfile.TemporaryDirectory(prefix='ordered-', dir=output.parent) as temporary:
        root = Path(temporary)
        raw = root / 'raw'
        con.execute(
            f'COPY (SELECT {projection},create_sort_key({sort_args}) AS {identifier(key)},'
            f'((row_number() OVER ()-1)//{width}) AS __dp_bucket FROM ({query}) input) '
            f'TO {literal(raw)} (FORMAT PARQUET, COMPRESSION ZSTD, PARTITION_BY (__dp_bucket),'
            'ROW_GROUP_SIZE 2048)', params)
        runs = []
        for index, path in enumerate(sorted(raw.rglob('*.parquet'))):
            target = root / f'run-{index:08}.parquet'
            copy_parquet(f'SELECT {columns} FROM read_parquet({literal(path)},hive_partitioning=false) '
                         f'ORDER BY {identifier(key)} ASC', target)
            runs.append(target)
        if not runs:
            # This path is only used after a failed wide query, but an empty
            # filtered result still needs a typed, readable export file.
            restored = ','.join(f'{value} AS {identifier(c["name"])}' for value, c in zip(values, schema))
            write_copy(con, f'SELECT {restored} FROM ({query}) input LIMIT 0', params, output, format=format)
            return
        map_name = '__dp_export_order'
        con.execute(f'CREATE TEMP TABLE {map_name}(position BIGINT,part INTEGER,row_index BIGINT)')
        try:
            generation = 0
            while len(runs) > 1:
                next_runs = []
                for group_index, start in enumerate(range(0, len(runs), 8)):
                    group = runs[start:start + 8]
                    if len(group) == 1:
                        next_runs.append(group[0])
                        continue
                    readers = [iter(keys(path)) for path in group]
                    heap = []
                    for part, reader in enumerate(readers):
                        item = next(reader, None)
                        if item is not None:
                            heapq.heappush(heap, (item[0], part, item[1]))
                    pieces = []
                    while heap:
                        batch = []
                        while heap and len(batch) < width:
                            _, part, row_index = heapq.heappop(heap)
                            batch.append((len(batch), part, row_index))
                            item = next(readers[part], None)
                            if item is not None:
                                heapq.heappush(heap, (item[0], part, item[1]))
                        con.execute(f'DELETE FROM {map_name}')
                        con.execute(
                            f'INSERT INTO {map_name} SELECT unnest(?::BIGINT[]), '
                            'unnest(?::INTEGER[]), unnest(?::BIGINT[])',
                            [list(values) for values in zip(*batch)])
                        spans = {}
                        for _, part, row_index in batch:
                            lo, hi = spans.get(part, (row_index, row_index))
                            spans[part] = min(lo, row_index), max(hi, row_index)
                        selected = ','.join('r.' + identifier(c) for c in stored)
                        branches = [
                            f'SELECT {selected},m.position FROM read_parquet({literal(group[part])},'
                            f'file_row_number=true,hive_partitioning=false) r JOIN {map_name} m '
                            f'ON m.part={part} AND m.row_index=r.file_row_number '
                            f'WHERE r.file_row_number BETWEEN {lo} AND {hi}'
                            for part, (lo, hi) in spans.items()]
                        piece = root / f'piece-{generation}-{group_index}-{len(pieces):08}.parquet'
                        copy_parquet(f'SELECT {columns} FROM ({" UNION ALL ".join(branches)}) '
                                     'ORDER BY position ASC', piece)
                        pieces.append(piece)
                    target = root / f'merge-{generation}-{group_index:08}.parquet'
                    files = '[' + ','.join(literal(path) for path in pieces) + ']'
                    copy_parquet(f'SELECT {columns} FROM read_parquet({files},hive_partitioning=false)', target)
                    next_runs.append(target)
                    for piece in pieces:
                        piece.unlink()
                    for path in group:
                        path.unlink()
                runs = next_runs
                generation += 1
            restored = ','.join(
                f'CAST({identifier(name)} AS {c["type"]}) AS {identifier(c["name"])}'
                if format == 'csv' and c['type'] in {'HUGEINT', 'UHUGEINT'} else
                f'{identifier(name)} AS {identifier(c["name"])}'
                for name, c in zip(physical, schema))
            final = f'SELECT {restored} FROM read_parquet({literal(runs[0])},hive_partitioning=false)'
            if limit is not None:
                final += f' LIMIT {int(limit)}'
            write_copy(con, final, [], output, format=format)
        finally:
            con.execute(f'DROP TABLE {map_name}')
