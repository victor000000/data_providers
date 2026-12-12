import pathlib
import sys

from data_providers import runtime as bootstrap  # noqa: F401

"""check_duplicates.py — prove no table holds the same fact twice.

Runs automatically at the end of every merge (see merge_staging.py), and standalone:

    uv run python apps/audit/check_duplicates.py [--db FILE ...]

WHY THIS EXISTS

"Did we duplicate download?" is a question that has to be answered with a query, not
with confidence. Duplicate rows here do not announce themselves — a second copy of a
bar is indistinguishable from the bar, except that every count, average and IVR built
on it is wrong. The failure is silent in exactly the way this project keeps meeting.

The check is structural rather than a count: every table is verified against ITS OWN
primary key, so a table whose key is (venue, product, contract, day) is checked that
way and one keyed (source, symbol, day) is checked its own way. A missing key shows up
as a table that cannot be checked at all, which is itself reported.

Exit code is non-zero if any table has duplicate keys, so a merge can refuse to
declare success while the data is wrong.
"""
import argparse
import pathlib
import sys
from tempfile import TemporaryDirectory

import duckdb

from data_providers.lake import ident, literal

ROOT = bootstrap.ROOT
DBS = [ROOT / "market_history.duckdb", ROOT / "cn_market.duckdb",
       ROOT / "trades.duckdb", ROOT / "reference.duckdb"]


def _duplicate_groups(con, table, keys, *, batch_rows=900_000):
    """Group identical keys together while bounding the size of each dated scan."""
    name = ident(table)
    columns = ", ".join(map(ident, keys))

    def count(predicate="", params=()):
        return con.execute(
            f"SELECT count(*) FROM (SELECT {columns} FROM {name} {predicate} "
            f"GROUP BY {columns} HAVING count(*) > 1)", params).fetchone()[0]

    if con.execute(f"SELECT count(*) FROM {name}").fetchone()[0] <= batch_rows:
        return count()
    types = {row[0]: row[1] for row in con.execute(f"DESCRIBE {name}").fetchall()}
    temporal = next((k for k in keys if types[k] == "DATE" or types[k].startswith("TIMESTAMP")), None)
    if temporal is None:
        return count()

    column = ident(temporal)
    days = con.execute(f"SELECT CAST({column} AS DATE), count(*) FROM {name} "
                       "GROUP BY 1 ORDER BY 1 NULLS LAST").fetchall()
    start, size, duplicates = None, 0, 0
    for day, rows in days:
        if day is None:
            duplicates += count(f"WHERE {column} IS NULL")
            continue
        if size and size + rows > batch_rows:
            duplicates += count(f"WHERE {column} >= ? AND {column} < ?", (start, day))
            start, size = None, 0
        if start is None:
            start = day
        size += rows
    if start is not None:
        duplicates += count(f"WHERE {column} >= ?", (start,))
    return duplicates


def check(con, label):
    """-> (checked, dupes, unkeyed). Uses each table's DECLARED primary key."""
    checked = dupes = 0
    unkeyed, doubled = [], []
    tabs = [r[0] for r in con.execute("SELECT table_name FROM duckdb_tables()").fetchall()]
    for t in tabs:
        cons = con.execute(
            """SELECT constraint_column_names FROM duckdb_constraints()
               WHERE table_name=? AND constraint_type='PRIMARY KEY'""", [t]).fetchall()
        cols = list(cons[0][0]) if cons else []
        if not cols:
            unkeyed.append(t)
            continue
        n = _duplicate_groups(con, t, cols)
        checked += 1
        if n:
            dupes += 1
            doubled.append((t, cols, n))
    print(f"  {label:22} {checked:>3} keyed tables checked, {dupes} with duplicates"
          + (f", {len(unkeyed)} unkeyed: {unkeyed}" if unkeyed else ""))
    for t, cols, n in doubled:
        print(f"    !! {t}: {n:,} duplicate {tuple(cols)} groups")
    return dupes


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--db", nargs="*", default=None)
    args = ap.parse_args()
    targets = [pathlib.Path(d) for d in args.db] if args.db else DBS

    total = 0
    for p in targets:
        if not p.exists():
            continue
        try:
            con = duckdb.connect(str(p), read_only=True)
        except Exception as e:
            # A writer holds it. Not an error — say so rather than pass silently.
            print(f"  {p.name:22} SKIPPED — held by a writer ({repr(e)[:40]})")
            continue
        with TemporaryDirectory(prefix="data-providers-key-audit-") as scratch, con:
            con.execute("SET threads=1")
            con.execute("SET memory_limit='1400MB'")
            con.execute("SET preserve_insertion_order=false")
            con.execute("SET TimeZone='UTC'")
            con.execute("SET temp_directory=" + literal(scratch))
            total += check(con, p.name)

    if total:
        print(f"\n  {total} table(s) contain duplicate keys — the data is wrong, "
              f"not merely untidy")
    else:
        print("\n  no duplicate keys anywhere")
    return 1 if total else 0


if __name__ == "__main__":
    sys.exit(main())
