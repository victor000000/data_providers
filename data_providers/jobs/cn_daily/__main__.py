"""CN daily close for one session.

    python -m data_providers.jobs.cn_daily acquire   --session 2026-12-10
    python -m data_providers.jobs.cn_daily stage     --session 2026-12-10
    python -m data_providers.jobs.cn_daily reproduce --session 2026-12-09 --out DIR
    python -m data_providers.jobs.cn_daily deliver   --session 2026-12-10

``acquire`` walks the registry in order, requesting each lane's inputs (each key at most
once; the session must have closed) and staging it before the next lane, since later lanes
read earlier stages. ``stage`` does the same from retained receipts only. ``reproduce`` rebuilds every
registered lane of an already delivered session into DIR and compares it with that
session's verified stages; it is the gate a code change must pass before new sessions.
``deliver`` merges, publishes and certifies the staged lanes.
"""
import argparse
import json
import sys
from datetime import date, datetime
from zoneinfo import ZoneInfo

from data_providers import lake
from data_providers.runtime import data_home

from . import exchanges, markets
from .deliver import deliver
from .lanes import REGISTRY, Context, previous_session_root, write
from .run import assert_closed, assert_full_session, read, session_root
from .stage import RUN_CLOCK, compare

SHANGHAI = ZoneInfo("Asia/Shanghai")


def selected(names):
    if not names:
        return REGISTRY
    chosen = [s for s in REGISTRY if s.name in names or s.family in names]
    unknown = set(names) - {s.name for s in chosen} - {s.family for s in chosen}
    if unknown:
        raise SystemExit(f"Unknown lanes or families: {sorted(unknown)}")
    return chosen


def exchange_acquire(home, session, release):
    root = session_root(home, session)
    outcome = {venue: exchanges.acquire_venue(home, root, session, venue, release)["items"]
               for venue in exchanges.VENUES}
    outcome["gfex-terms"] = markets.acquire_gfex_terms(home, root, session, release)
    return outcome


def run(home, session, specs, *, network):
    """Stage ``specs`` in registry order; with ``network``, first acquire each lane's inputs."""
    release = lake.current(home).id
    with lake.connect_store(home, "reference", backend="parquet", release=release) as db:
        assert_full_session(db, session)
    root = session_root(home, session)
    results = {}
    if network:
        assert_closed(session)
        results["exchanges"] = exchange_acquire(home, session, release)
    ctx = Context(home, root, session, release, previous_root=previous_session_root(home, session, release))
    for spec in specs:
        if (root / spec.name / "normalized" / "stage.json").is_file():
            results[spec.name] = "already_staged"
            continue
        if network and spec.acquire:
            results[spec.name + ":acquire"] = spec.acquire(ctx)
        lane, status = spec.build(ctx)
        if lane is None:
            results[spec.name] = "not_applicable"
            continue
        results[spec.name] = {k: v["rows"] for k, v in write(lane, status, home).items()}
    return results


# Reference lanes whose recorded bytes cannot be regenerated, with the columns excluded and why.
# Every other column of these lanes must still match exactly.
_ADDED_TERMS = dict(
    ignore=frozenset({"expiry", "tenor_days"}),
    reason="The 2026-12-09 lanes predate the 2026-12-12 change that records the selected series' official "
           "option expiry and tenor for CZCE and SHFE/INE native IV; every other column matches exactly.")
KNOWN_DEVIATIONS = {
    ("2026-12-09", "screener-iv-czce"): _ADDED_TERMS,
    ("2026-12-09", "screener-iv-shfe"): _ADDED_TERMS,
    ("2026-12-09", "gfex-si-selected-traded-pair"): dict(
        ignore=frozenset({"receipt_id", "raw_sha256", "original_receipt_sha256",
                          "raw_path", "original_receipt_path"}),
        reason="The legacy selection.json listed native rows in Python set-iteration order, which "
               "depends on the hash seed, so its bytes and content-derived receipt ID are not "
               "reproducible. The IV, pair, expiry and every other value match exactly."),
}


def reproduce(home, session, specs, out):
    root = session_root(home, session)
    differences = {}
    previous = None
    for spec in specs:
        reference = root / spec.name / "normalized" / "stage.json"
        if not reference.is_file():
            continue  # a conditional lane the reference session did not need
        release = read(reference)["release"]
        previous = previous or previous_session_root(home, session, release)
        ctx = Context(home, root, session, release, out=out, reference=reference.parents[1],
                      previous_root=previous)
        lane, status = spec.build(ctx)
        if lane is None:
            differences[spec.name] = "builder produced no lane"
            continue
        write(lane, status, home)
        ignore = RUN_CLOCK | KNOWN_DEVIATIONS.get((str(session), spec.name), {}).get("ignore", frozenset())
        diff = compare(lane.folder / "normalized" / "stage.json", reference, ignore=ignore)
        if diff:
            differences[spec.name] = diff
    return differences


def dictionary_admissions(root, lanes):
    """The GFEX contract dictionary is a current snapshot dated by its fetch day.

    Admit that day for the ``gfex`` lane's contract snapshots, read from the retained
    dictionary results (whole and per product), never from the stage itself.
    """
    if "gfex" not in lanes:
        return {}
    days = set()
    for note in [root / "gfex-terms" / "result.json", *sorted((root / "gfex-product-terms").glob("*/result.json"))]:
        if note.is_file():
            record = read(note)
            if record.get("report_day"):
                days.add(record["report_day"])
            elif record.get("received_at"):
                days.add(str(datetime.fromisoformat(record["received_at"]).astimezone(SHANGHAI).date()))
    return {"gfex": sorted(days)} if days else {}


def main(argv=None):
    parser = argparse.ArgumentParser(prog="python -m data_providers.jobs.cn_daily")
    parser.add_argument("command", choices=("acquire", "stage", "reproduce", "deliver"))
    parser.add_argument("--session", required=True, type=date.fromisoformat)
    parser.add_argument("--lanes", nargs="*", help="Lane names or families (default: all)")
    parser.add_argument("--out", help="Output folder for reproduce")
    args = parser.parse_args(argv)
    home = data_home()
    specs = selected(args.lanes)
    if args.command in ("acquire", "stage"):
        result = run(home, args.session, specs, network=args.command == "acquire")
    elif args.command == "reproduce":
        if not args.out:
            parser.error("reproduce requires --out")
        result = reproduce(home, args.session, specs, args.out)
        print(json.dumps(result, indent=2, default=str))
        return 1 if result else 0
    else:
        root = session_root(home, args.session)
        lanes = [s.name for s in specs if (root / s.name / "normalized" / "stage.json").is_file()]
        result = deliver(home, root, args.session, lanes, admissions=dictionary_admissions(root, lanes))
    print(json.dumps(result, indent=2, default=str))
    return 0


if __name__ == "__main__":
    sys.exit(main())
