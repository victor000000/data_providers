"""Recover source-qualified futures observations from retained verified CFFEX reports."""
import argparse
from collections import Counter
from datetime import UTC, date, datetime
import fcntl
import json
from pathlib import Path
from zipfile import ZipFile, is_zipfile

import duckdb

from data_providers import MarketData, lake
from data_providers.data.schema.cn import FUTURES_DAILY_OBSERVATIONS_DDL
from data_providers.providers.cffex_history import SOURCE, futures_daily
from data_providers.runtime import data_home

DATASET = "cn_futures_daily_observations"
TABLE = "futures_daily_observations"
KEYS = "venue,product,contract,day,source"


def verified_content(record):
    receipt_id, parameters, raw_path, raw_hash, note_path, note_hash = record
    raw, note = Path(raw_path), Path(note_path)
    if lake.digest(raw) != raw_hash or lake.digest(note) != note_hash:
        raise ValueError(f"Changed original CFFEX receipt {receipt_id}")
    metadata = json.loads(parameters)
    day = date.fromisoformat(metadata["day"])
    content = raw.read_bytes()
    if is_zipfile(raw):
        member = metadata["archive_member"]
        if member != day.strftime("%Y%m%d_1.csv"):
            raise ValueError(f"CFFEX archive member date mismatch for {receipt_id}")
        with ZipFile(raw) as archive:
            content = archive.read(member)
    return day, metadata, content


def collect(home, release):
    """Read and validate original receipts without changing stores or using the network."""
    with lake.connect_store(home, "cn", backend="parquet", release=release) as con:
        records = con.execute("""SELECT receipt_id,native_parameters,raw_path,raw_sha256,
                original_receipt_path,original_receipt_sha256
            FROM source_receipts WHERE datasource_tag=?
              AND provenance_status='raw_checksum_verified'
              AND json_extract_string(native_parameters,'$.dataset')='cn_daily'
            ORDER BY json_extract_string(native_parameters,'$.day'),receipt_id""", [SOURCE]).fetchall()
    observations = {}
    input_receipts = []
    for record in records:
        day, metadata, content = verified_content(record)
        parsed = futures_daily(content, day)
        expected = metadata.get("contract_ids")
        actual = {"CFFEX:" + row[2] for row in parsed}
        if not isinstance(expected, list) or len(expected) != len(set(expected)) or set(expected) != actual:
            raise ValueError(f"CFFEX contract membership mismatch for {record[0]}")
        for row in parsed:
            key = row[0], row[1], row[2], row[3], row[11]
            if key in observations:
                raise ValueError(f"Ambiguous CFFEX report for {key}")
            observations[key] = (*row, record[0], None, "raw_checksum_verified")
        input_receipts.append(dict(receipt_id=record[0], day=str(day), raw_path=record[2],
                                   raw_sha256=record[3], original_receipt_path=record[4],
                                   original_receipt_sha256=record[5]))
    if not observations:
        raise ValueError("No verified retained CFFEX futures reports")
    return sorted(observations.values()), input_receipts


def write_json(path, value):
    pending = path.with_suffix(".tmp")
    pending.write_text(json.dumps(value, indent=2, default=str) + "\n")
    pending.replace(path)


def stage(home, release, folder):
    rows, receipts = collect(home, release)
    folder.mkdir(parents=True, exist_ok=True)
    artifact = folder / (TABLE + ".parquet")
    with lake.configured_connection() as con:
        con.execute(FUTURES_DAILY_OBSERVATIONS_DDL)
        con.executemany(f"INSERT INTO {TABLE} VALUES ({','.join('?' for _ in rows[0])})", rows)
        con.execute(f"COPY (SELECT * FROM {TABLE} ORDER BY ALL) TO {lake.literal(artifact)} (FORMAT PARQUET)")
    result = dict(input_release=release, artifact=str(artifact), rows=len(rows),
                  artifact_sha256=lake.digest(artifact), source=SOURCE, input_receipts=receipts,
                  dates=len({row[3] for row in rows}), products=dict(Counter(row[1] for row in rows)))
    write_json(folder / "stage-proof.json", result)
    return result


def relation(proof):
    return f"SELECT * FROM read_parquet({lake.literal(proof['artifact'])})"


def exact(con, proof):
    expected = relation(proof)
    actual = f"SELECT t.* FROM {TABLE} t SEMI JOIN ({expected}) e USING ({KEYS})"
    if lake.exact_mismatch(con, actual, expected):
        raise ValueError("CFFEX source observations differ from verified staged rows")
    if con.execute(f"SELECT count(*) FROM ({actual})").fetchone()[0] != proof["rows"]:
        raise ValueError("CFFEX source observation count mismatch")


def merge(home, proof):
    with (home / "var/maintenance/writer.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        with lake.configured_connection() as con:
            con.execute(f"ATTACH {lake.literal(home / lake.STORES['cn'])} AS canonical")
            con.execute("USE canonical")
            con.execute("BEGIN")
            try:
                con.execute(FUTURES_DAILY_OBSERVATIONS_DDL)
                con.execute(f"INSERT INTO {TABLE} {relation(proof)} ON CONFLICT DO NOTHING")
                exact(con, proof)
                con.execute("COMMIT")
            except BaseException:
                con.execute("ROLLBACK")
                raise
            con.execute("CHECKPOINT")


def verify(home, release, proof):
    results = {}
    with lake.configured_connection() as scratch:
        cursor = scratch.execute(f"SELECT * FROM ({relation(proof)})")
        columns = [item[0] for item in cursor.description]
        expected = cursor.fetchall()
    by_year = {}
    for row in expected:
        by_year.setdefault(row[3].year, set()).add(tuple(row))
    for backend in ("duckdb", "parquet"):
        pin = release if backend == "parquet" else None
        with lake.connect_store(home, "cn", backend=backend, release=pin) as con:
            exact(con, proof)
        reader = MarketData(home, backend=backend, release=pin)
        count = 0
        for year, wanted in sorted(by_year.items()):
            days = [row[3] for row in wanted]
            rows = reader.read_tagged(DATASET, venue="CFFEX", source=SOURCE,
                                      start=str(min(days)), end=str(max(days)), limit=100000)
            wanted_keys = {(row[0], row[1], row[2], row[3], row[11]) for row in wanted}
            rows = [row for row in rows if
                    (row["venue"], row["product"], row["contract"], row["day"], row["source"]) in wanted_keys]
            if {tuple(row[name] for name in columns) for row in rows} != wanted or len(rows) != len(wanted):
                raise ValueError("CFFEX observations SDK readback mismatch")
            if any(row["source_receipt_id"] != row["receipt_id"] for row in rows):
                raise ValueError("CFFEX observation lost its explicit receipt")
            count += len(rows)
        results[backend] = count
    return results


def run(home, folder, *, publish=False):
    """Resume the staged input scope and merge it transactionally."""
    home = Path(home).resolve()
    folder = Path(folder).resolve()
    folder.mkdir(parents=True, exist_ok=True)
    with (folder / "owner.lock").open("a") as owner:
        fcntl.flock(owner, fcntl.LOCK_EX | fcntl.LOCK_NB)
        path = folder / "stage-proof.json"
        proof = json.loads(path.read_text()) if path.exists() else stage(home, lake.current(home).id, folder)
        if lake.digest(Path(proof["artifact"])) != proof["artifact_sha256"]:
            raise ValueError("Changed staged CFFEX observations")
        for item in proof["input_receipts"]:
            if (lake.digest(Path(item["raw_path"])) != item["raw_sha256"]
                    or lake.digest(Path(item["original_receipt_path"])) != item["original_receipt_sha256"]):
                raise ValueError("Changed CFFEX input after staging")
        merge(home, proof)
        result = dict(status="verified_merged", stage=proof)
        if publish:
            current = lake.current(home)
            try:
                with lake.connect_store(home, "cn", backend="parquet", release=current.id) as con:
                    exact(con, proof)
            except (FileNotFoundError, duckdb.CatalogException, ValueError):
                release = lake.publish(home, wait_for_writer=True)["release"]
            else:
                release = current.id
            results = verify(home, release, proof)
            whole = lake.verify(home, release, workers=2)
            if not whole["ok"]:
                raise ValueError("CFFEX observations release verification failed")
            result.update(status="verified_published", release=release, sdk=results,
                          exact_differences=[0, 0], whole_release=whole)
        write_json(folder / "verified-delivery.json", result)
        return result


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--home", type=Path)
    parser.add_argument("--output", type=Path)
    parser.add_argument("--execute", action="store_true")
    parser.add_argument("--publish", action="store_true")
    args = parser.parse_args(argv)
    home = args.home or data_home()
    if args.publish and not args.execute:
        parser.error("--publish requires --execute")
    if not args.execute:
        rows, receipts = collect(home, lake.current(home).id)
        print(json.dumps(dict(rows=len(rows), reports=len(receipts), source=SOURCE)))
        return
    folder = args.output or home / "var/maintenance" / datetime.now(UTC).strftime("cffex-source-observations-%Y%m%dT%H%M%SZ")
    result = run(home, folder, publish=args.publish)
    print(json.dumps(dict(status=result["status"], release=result.get("release"),
                          rows=result["stage"]["rows"]), indent=2))


if __name__ == "__main__":
    main()
