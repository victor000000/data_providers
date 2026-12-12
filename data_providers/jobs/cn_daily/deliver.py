"""Merge one session's verified CN stages, publish, and certify the public release.

Sequence (each step leaves a resumable receipt under ``<root>/publications/<scope digest>``):

1. ``collect``: every selected lane stage must be checksummed, schema-compatible with the
   parent release, and carry dates inside its admitted window (the session and its
   neighbouring sessions, or an explicit dated admission for retained historical evidence).
2. ``precheck``: CHECK constraints of the live store, primary keys, and raw/receipt custody.
3. ``merge``: under the maintenance writer lock and only while CURRENT is still the frozen
   parent, insert missing keys and require the store rows to equal the stage exactly.
4. ``lake.publish``, then a pinned readback comparing the public rows with the stages in both
   directions, and a whole-release partition verification.
"""
import json
from collections import defaultdict
from contextlib import contextmanager
from datetime import date
from hashlib import sha256
from pathlib import Path

from data_providers import lake

from .run import locked, now, read, save

DATE_KEYS = ("day", "report_date", "session_date")


def neighbours(snapshot, session):
    """Return (previous, next) open CN sessions around ``session`` from the reference calendar."""
    with lake.configured_connection() as db:
        query = snapshot.query("reference", "calendar")
        prev, nxt = db.execute(f"""SELECT
              (SELECT max(day) FROM ({query}) WHERE venue='CN' AND is_open AND day<?),
              (SELECT min(day) FROM ({query}) WHERE venue='CN' AND is_open AND day>?)""",
                               [session, session]).fetchone()
    return prev, nxt


def collect(home, root, lanes, parent, session, admissions=None):
    """Load the stage manifests of ``lanes`` and group their artifacts by store and table.

    ``admissions`` maps a lane name to an explicit list of ISO dates that lane may carry in
    addition to the default window; it documents retained historical evidence.
    """
    session = date.fromisoformat(str(session))
    snapshot = lake.Release(home, parent)
    prev, nxt = neighbours(snapshot, session)
    admissions = admissions or {}
    groups = defaultdict(lambda: defaultdict(list))
    proofs = {}
    for lane in sorted(lanes):
        proof = Path(root) / lane / "normalized" / "stage.json"
        item = read(proof)
        proofs[lane] = dict(file=str(proof), sha256=lake.digest(proof),
                            rows={k: v["rows"] for k, v in item["artifacts"].items()})
        staged_release = lake.Release(home, item["release"])
        allowed = {str(d) for d in (prev, session, nxt) if d} | set(admissions.get(lane, ()))
        for key, artifact in item["artifacts"].items():
            store, table = key.split(".")
            path = Path(artifact["path"])
            if path.parent != proof.parent or artifact["sha256"] != lake.digest(path):
                raise ValueError(f"{lane}: {key} artifact is not the checksummed stage file")
            if store not in ("cn", "reference", "history") or artifact["rows"] <= 0:
                raise ValueError(f"{lane}: {key} is not a deliverable stage table")
            base, scoped = snapshot.table(store, table), staged_release.table(store, table)
            if (base["schema"], base["primary_key"]) != (scoped["schema"], scoped["primary_key"]):
                raise ValueError(f"{lane}: {key} schema differs from parent {parent}")
            column = next((k for k in DATE_KEYS if k in base["primary_key"]), None)
            if column:
                with lake.configured_connection() as db:
                    dates = {str(d) for d, in db.execute(
                        f"SELECT DISTINCT {lake.ident(column)} FROM read_parquet(?)", [str(path)]).fetchall()}
                outside = sorted(dates - allowed)
                if outside:
                    raise ValueError(f"{lane}: {key} carries unadmitted dates {outside[:5]}")
            groups[store][table].append(artifact)
    return groups, proofs


def staged_rows(db, snapshot, store, table, parts):
    """Materialize typed staged rows as TEMP ``staged``; return (rows, store selection template)."""
    spec = snapshot.table(store, table)
    keys = spec["primary_key"]
    names = ",".join(map(lake.ident, keys))
    files = ",".join(lake.literal(p["path"]) for p in parts)
    db.execute("CREATE OR REPLACE TEMPORARY TABLE staged AS "
               + lake.typed_query(f"read_parquet([{files}], hive_partitioning=false)", spec["schema"]))
    if db.execute("SELECT count(*) FROM staged").fetchone()[0] != sum(p["rows"] for p in parts):
        raise ValueError(f"{store}.{table}: staged row count differs from manifests")
    nulls = " OR ".join(lake.ident(c) + " IS NULL" for c in keys)
    if db.execute(f"SELECT EXISTS(FROM staged WHERE {nulls})").fetchone()[0]:
        raise ValueError(f"{store}.{table}: NULL primary key")
    if db.execute(f"SELECT EXISTS(SELECT {names} FROM staged GROUP BY ALL HAVING count(*)>1)").fetchone()[0]:
        # Identical rows staged by two lanes are one observation; contradictory rows are an error.
        db.execute("CREATE OR REPLACE TEMPORARY TABLE staged AS SELECT DISTINCT * FROM staged")
        if db.execute(f"SELECT EXISTS(SELECT {names} FROM staged GROUP BY ALL HAVING count(*)>1)").fetchone()[0]:
            raise ValueError(f"{store}.{table}: contradictory stages for one primary key")
    count = db.execute("SELECT count(*) FROM staged").fetchone()[0]
    column = next((k for k in DATE_KEYS if k in keys), None)
    predicate = "TRUE"
    if column:
        lo, hi = db.execute(f"SELECT min({lake.ident(column)}), max({lake.ident(column)}) FROM staged").fetchone()
        predicate = f"t.{lake.ident(column)} BETWEEN DATE {lake.literal(str(lo))} AND DATE {lake.literal(str(hi))}"
    if len(keys) == 1:
        ids = [v for v, in db.execute(f"SELECT {names} FROM staged").fetchall()]
        predicate = f"t.{names} IN ({','.join(map(lake.literal, ids))})"
    return count, "SELECT t.* FROM {table} t SEMI JOIN staged s USING (" + names + ") WHERE " + predicate


# Observation tables whose rows can be re-observed on the same key by a later fetch: a row
# already published with identical values outside these provenance columns is covered by
# the published one (the later receipt is still delivered as evidence). Any other value
# difference under the same key is a conflict.
COVERED_BY_PUBLISHED = {("cn", "option_contract_snapshots"): ("source_receipt", "raw_sha256", "received_at")}


def drop_covered(db, snapshot, store, table, published):
    """Remove staged rows already published with identical non-provenance values; return the count.

    ``published`` is a SQL relation of the rows to compare against (the live store table or a
    release query). Raises when a staged key is published with different values.
    """
    provenance = COVERED_BY_PUBLISHED.get((store, table))
    if provenance is None:
        return 0
    spec = snapshot.table(store, table)
    keys = spec["primary_key"]
    compared = [d["name"] for d in spec["schema"] if d["name"] not in keys and d["name"] not in provenance]
    on = " AND ".join(f"s.{lake.ident(c)} = p.{lake.ident(c)}" for c in keys)
    differ = " OR ".join(f"s.{lake.ident(c)} IS DISTINCT FROM p.{lake.ident(c)}" for c in compared)
    differing = db.execute(f"SELECT count(*) FROM staged s JOIN {published} p ON {on} WHERE {differ}").fetchone()[0]
    if differing:
        raise ValueError(f"{store}.{table}: {differing} staged rows contradict published rows under the same key")
    same_provenance = " AND ".join(f"s.{lake.ident(c)} IS NOT DISTINCT FROM p.{lake.ident(c)}" for c in provenance)
    covered = db.execute(f"SELECT count(*) FROM staged s JOIN {published} p ON {on} "
                         f"WHERE NOT ({same_provenance})").fetchone()[0]
    if covered:
        db.execute(f"CREATE OR REPLACE TEMPORARY TABLE staged AS SELECT s.* FROM staged s WHERE NOT EXISTS "
                   f"(SELECT 1 FROM {published} p WHERE {on} AND NOT ({same_provenance}))")
    return covered


def custody(db, cache):
    """Every staged receipt's original note and raw bytes must still hash to their indexed values."""
    for tag, rid, note, note_sha, raw, raw_sha in db.execute(
            "SELECT datasource_tag,receipt_id,original_receipt_path,original_receipt_sha256,"
            "raw_path,raw_sha256 FROM staged").fetchall():
        for name, expected in ((note, note_sha), (raw, raw_sha)):
            if not (name and expected):
                raise ValueError(f"Receipt {rid} lacks retained custody")
            if name not in cache:
                cache[name] = lake.digest(Path(name))
            if cache[name] != expected:
                raise ValueError(f"Retained file changed: {name}")
        if rid != sha256(json.dumps([tag, note_sha, raw_sha]).encode()).hexdigest():
            raise ValueError(f"Receipt ID {rid} is not content-derived")


def exact(db, selection, count, label):
    db.execute("CREATE OR REPLACE TEMPORARY TABLE found AS " + selection)
    if db.execute("SELECT count(*) FROM found").fetchone()[0] != count:
        raise ValueError(f"{label}: selected rows differ in count from the stage")
    if lake.exact_mismatch(db, "FROM found", "FROM staged", rows=count):
        raise ValueError(f"{label}: selected rows differ from the stage")
    db.execute("DROP TABLE found")


def precheck(home, groups, parent):
    snapshot = lake.Release(home, parent)
    base = Path(home) / "var" / "maintenance"
    cache, counts = {}, {}
    with lake.configured_connection() as db:
        db.execute("SET memory_limit='2GB'")
        for store, group in sorted(groups.items()):
            checks = defaultdict(list)
            with (base / "writer.lock").open("a") as handle:
                import fcntl
                fcntl.flock(handle, fcntl.LOCK_SH)
                db.execute(f"ATTACH {lake.literal(Path(home) / lake.STORES[store])} AS schema_source (READ_ONLY)")
                try:
                    for table, expr in db.execute(
                            "SELECT table_name,expression FROM duckdb_constraints() "
                            "WHERE database_name='schema_source' AND constraint_type='CHECK'").fetchall():
                        checks[table].append(expr)
                finally:
                    db.execute("DETACH schema_source")
            for table, parts in sorted(group.items()):
                n, _ = staged_rows(db, snapshot, store, table, parts)
                n -= drop_covered(db, snapshot, store, table, "(" + snapshot.query(store, table) + ")")
                for expr in checks[table]:
                    if db.execute(f"SELECT count(*) FROM staged WHERE NOT ({expr})").fetchone()[0]:
                        raise ValueError(f"{store}.{table} violates {expr}")
                if table == "source_receipts":
                    custody(db, cache)
                counts[f"{store}.{table}"] = n
    return counts, len(cache)


@contextmanager
def writer(home):
    import fcntl
    with (Path(home) / "var" / "maintenance" / "writer.lock").open("a") as handle:
        fcntl.flock(handle, fcntl.LOCK_EX)
        yield


def merge(home, run, groups, parent):
    """Insert missing staged keys into the live stores; resumable per store through a lease."""
    snapshot = lake.Release(home, parent)
    for store, group in sorted(groups.items()):
        with writer(home):
            if lake.current(home).id != parent:
                raise RuntimeError(f"CURRENT moved away from the frozen parent {parent}")
            signature = {t: [(p["path"], p["sha256"]) for p in parts] for t, parts in group.items()}
            stage_set = sha256(json.dumps(signature, sort_keys=True).encode()).hexdigest()
            lease = Path(run) / f"merge-{store}.json"
            if lease.is_file() and read(lease)["stage_set"] == stage_set:
                continue
            stats, cache = {}, {}
            with lake.configured_connection() as db:
                db.execute("SET threads=1")
                db.execute("SET memory_limit='3GB'")
                db.execute(f"ATTACH {lake.literal(Path(home) / lake.STORES[store])} AS canonical")
                db.execute("USE canonical")
                db.execute("BEGIN")
                try:
                    for table, parts in sorted(group.items(), key=lambda i: (i[0] != "source_receipts", i[0])):
                        count, template = staged_rows(db, snapshot, store, table, parts)
                        covered = drop_covered(db, snapshot, store, table, lake.ident(table))
                        count -= covered
                        if table == "source_receipts":
                            custody(db, cache)
                        keys = ",".join(map(lake.ident, snapshot.table(store, table)["primary_key"]))
                        actual = template.format(table=lake.ident(table))
                        before = db.execute(f"SELECT count(*) FROM ({actual})").fetchone()[0]
                        if before < count:
                            selection = ("FROM staged" if before == 0 else
                                         f"SELECT s.* FROM staged s ANTI JOIN ({actual}) t USING ({keys})")
                            db.execute(f"INSERT INTO {lake.ident(table)} BY NAME {selection}")
                        exact(db, actual, count, f"{store}.{table}")
                        stats[table] = dict(verified=count, added=count - before, covered_by_published=covered)
                    db.execute("COMMIT")
                except BaseException:
                    try:
                        db.execute("ROLLBACK")
                    except Exception:  # noqa: BLE001 - the original error is re-raised
                        pass
                    raise
            save(lease, dict(parent=parent, stage_set=stage_set, tables=stats,
                             custody_files=len(cache), utc=now()))


def readback(home, groups, release, parent):
    published, snapshot = lake.Release(home, release), lake.Release(home, parent)
    result = {}
    for store, group in sorted(groups.items()):
        for table, parts in sorted(group.items()):
            row, prior = published.table(store, table), snapshot.table(store, table)
            if row["schema_sha256"] != prior["schema_sha256"]:
                raise ValueError(f"{store}.{table} schema changed in {release}")
            with lake.configured_connection() as db:
                db.execute("SET threads=1")
                db.execute("SET memory_limit='2GB'")
                count, template = staged_rows(db, snapshot, store, table, parts)
                covered = drop_covered(db, snapshot, store, table, "(" + snapshot.query(store, table) + ")")
                count -= covered
                exact(db, template.format(table="(" + published.query(store, table) + ")"), count,
                      f"{store}.{table}")
                delta = row["rows"] - prior["rows"]
                if delta != count:
                    already = db.execute("SELECT count(*) FROM (" + template.format(
                        table="(" + snapshot.query(store, table) + ")") + ")").fetchone()[0]
                    if delta < count - already:
                        raise ValueError(f"{store}.{table}: release lost rows ({delta} < {count - already})")
            result[f"{store}.{table}"] = dict(selected_rows=count, manifest_row_delta=delta,
                                              **({"covered_by_published": covered} if covered else {}))
    return result


def deliver(home, root, session, lanes, *, admissions=None, progress=print):
    """Publish ``lanes`` of one session once; return the certificate of the verified release."""
    home, root = Path(home), Path(root)
    base = home / "var" / "maintenance"
    with locked(base / "cn-daily-publication.lock"):
        parent = lake.current(home).id
        groups, proofs = collect(home, root, lanes, parent, session, admissions)
        files = {lane: proof["sha256"] for lane, proof in proofs.items()}
        digest = sha256(json.dumps(files, sort_keys=True).encode()).hexdigest()
        run = root / "publications" / digest
        run.mkdir(parents=True, exist_ok=True)
        final = run / "certificate.json"
        if final.exists():
            prior = read(final)
            if prior["exact_differences"] == [0, 0] and prior["whole_release"]["ok"]:
                return prior
        scope = run / "scope.json"
        if not scope.exists():
            save(scope, dict(parent=parent, session=str(session), stage_hashes=files,
                             admissions=admissions or {}, utc=now()))
        frozen = read(scope)
        if frozen["stage_hashes"] != files:
            raise RuntimeError("Stage set changed after the scope was frozen")
        parent = frozen["parent"]
        check = run / "precheck.json"
        if not check.exists():
            counts, files_checked = precheck(home, groups, parent)
            save(check, dict(rows=counts, checked_raw_and_receipt_files=files_checked, utc=now()))
        saved = read(check)
        pointer = run / "published.json"
        if not pointer.exists():
            current = lake.current(home)
            if current.id != parent:
                raise RuntimeError(f"CURRENT is {current.id}, not the frozen parent {parent}; re-run to rescope")
            merge(home, run, groups, parent)
            manifest = lake.publish(home, private=False, wait_for_writer=True,
                                    reuse_if_current_changed=parent, progress=progress)
            release = lake.Release(home, manifest["release"])
            if release.manifest["parent"] != parent or "trades" in release.manifest["stores"]:
                raise RuntimeError(f"Unexpected publication {release.id}")
            save(pointer, dict(release=release.id, parent=parent, utc=now()))
        release = lake.Release(home, read(pointer)["release"])
        manifest_sha = lake.digest(release.root / "snapshots" / release.id / "manifest.json")
        pinned = run / "pinned-readback.json"
        if not pinned.exists():
            tables = readback(home, groups, release.id, parent)
            if {k: v["selected_rows"] for k, v in tables.items()} != saved["rows"]:
                raise ValueError("Readback rows differ from the precheck")
            save(pinned, dict(release=release.id, manifest_sha256=manifest_sha, tables=tables,
                              exact_differences=[0, 0], utc=now()))
        result = read(pinned)
        whole = lake.verify(home, release.id, workers=2)
        if not (whole["ok"] and whole["release"] == release.id):
            raise ValueError(f"Whole-release verification failed for {release.id}")
        certificate = dict(release=release.id, parent=parent, session=str(session), market="CN",
                           source_stages=proofs, manifest_sha256=manifest_sha,
                           scope_sha256=lake.digest(scope), tables=result["tables"],
                           rows=sum(saved["rows"].values()),
                           checked_raw_and_receipt_files=saved["checked_raw_and_receipt_files"],
                           exact_differences=[0, 0], whole_release=whole, verified_utc=now())
        save(final, certificate)
        save(root / "verified-delivery.json", certificate)
        return certificate
