"""Typed, checksummed per-lane stages and exact comparison against a reference stage.

A lane's rows are collected as tuples in the parent release's column order. ``write``
types them against the published schema, rejects NULL or duplicated primary keys, and
writes ``<lane>/normalized/<store>-<table>.parquet`` plus ``stage.json``: the format the
verified merge, publication and the screener already read.
"""
from collections import Counter, defaultdict
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path

import pandas as pd

from data_providers import lake, provenance

from .run import now, read, save

# Columns that record when this run happened rather than what the source said.
RUN_CLOCK = frozenset({"ingested_at"})


class Lane:
    """Rows and accounting notes for one lane of one session."""

    def __init__(self, root, name, release):
        self.root, self.name, self.release = Path(root), name, release
        self.rows = defaultdict(list)
        self.notes = Counter()
        self.clock = datetime.now(UTC).replace(tzinfo=None)

    @property
    def folder(self):
        return self.root / self.name

    def add(self, store, table, row):
        self.rows[store, table].append(tuple(row))

    def receipt(self, store, *, datasource_tag, provider, receipt_path, raw_path=None,
                endpoint=None, parameters=None, received_at=None):
        """Index one retained source receipt in ``store`` and return its content-derived ID."""
        record = provenance.receipt_envelope(
            datasource_tag=datasource_tag, provider=provider, receipt_path=receipt_path,
            raw_path=raw_path, endpoint=endpoint, parameters=parameters, received_at=received_at)
        self.add(store, "source_receipts", record.values())
        return record

    def staged(self):
        return (self.folder / "normalized" / "stage.json").is_file()

    def write(self, home, status=None):
        folder = self.folder / "normalized"
        folder.mkdir(parents=True, exist_ok=True)
        snapshot = lake.Release(home, self.release)
        outputs = {}
        for (store, table), data in sorted(self.rows.items()):
            schema = snapshot.table(store, table)
            cols = [d["name"] for d in schema["schema"]]
            pk = ",".join(map(lake.ident, schema["primary_key"]))
            if not all(len(r) == len(cols) for r in data):
                raise ValueError(f"{self.name}: {store}.{table} rows do not match {len(cols)} columns")
            definition = ",".join(lake.ident(d["name"]) + " " + d["type"] for d in schema["schema"])
            target = folder / f"{store}-{table}.parquet"
            with lake.configured_connection() as db:
                db.execute("SET threads=2")
                db.execute(f"CREATE TEMP TABLE staged ({definition})")
                for i in range(0, len(data), 4000):
                    batch = [tuple(str(x) if isinstance(x, Decimal) else x for x in row)
                             for row in data[i:i + 4000]]
                    db.register("incoming", pd.DataFrame.from_records(batch, columns=cols))
                    db.execute("INSERT INTO staged SELECT * FROM incoming")
                    db.unregister("incoming")
                nulls = " OR ".join(lake.ident(c) + " IS NULL" for c in schema["primary_key"])
                if db.execute(f"SELECT count(*) FROM staged WHERE {nulls}").fetchone() != (0,):
                    raise ValueError(f"{self.name}: NULL primary key in {store}.{table}")
                dupes = db.execute(f"SELECT count(*) FROM (SELECT {pk} FROM staged GROUP BY ALL "
                                   "HAVING count(*)>1)").fetchone()
                if dupes != (0,):
                    raise ValueError(f"{self.name}: duplicated primary key in {store}.{table}")
                pending = target.with_suffix(".pending.parquet")
                db.execute(f"COPY (SELECT * FROM staged ORDER BY {pk}) TO {lake.literal(pending)} "
                           "(FORMAT PARQUET)")
                assert not lake.exact_mismatch(db, "FROM staged",
                                               f"FROM read_parquet({lake.literal(pending)})", rows=len(data))
                pending.replace(target)
            outputs[f"{store}.{table}"] = dict(path=str(target), rows=len(data), sha256=lake.digest(target))
        if status is not None:
            save(self.folder / "status.json", status)
        save(folder / "stage.json", dict(release=self.release, artifacts=outputs,
                                         accounting=dict(self.notes), verified_utc=now()))
        return outputs


def compare(candidate, reference, *, ignore=RUN_CLOCK):
    """Compare two stage manifests table by table, in both directions, excluding run-clock columns.

    Returns ``{table: (rows only in candidate, rows only in reference)}``; an empty result
    means the candidate reproduces the reference exactly.
    """
    new, old = read(candidate)["artifacts"], read(reference)["artifacts"]
    differences = {}
    for table in sorted(set(new) | set(old)):
        if table not in new or table not in old:
            differences[table] = (new.get(table, {}).get("rows", 0), old.get(table, {}).get("rows", 0))
            continue
        with lake.configured_connection() as db:
            left, right = new[table]["path"], old[table]["path"]
            cols = [c for c, *_ in db.execute(f"DESCRIBE SELECT * FROM read_parquet({lake.literal(right)})")
                    .fetchall() if c not in ignore]
            select = ",".join(map(lake.ident, cols))
            a = f"SELECT {select} FROM read_parquet({lake.literal(left)})"
            b = f"SELECT {select} FROM read_parquet({lake.literal(right)})"
            extra = db.execute(f"SELECT count(*) FROM ({a} EXCEPT ALL {b})").fetchone()[0]
            missing = db.execute(f"SELECT count(*) FROM ({b} EXCEPT ALL {a})").fetchone()[0]
        if extra or missing:
            differences[table] = (extra, missing)
    return differences
