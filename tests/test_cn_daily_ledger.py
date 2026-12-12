import csv
import gzip
import json
from datetime import date, timedelta

import duckdb
import pytest

from data_providers.jobs.cn_daily import ledger
from data_providers.lake import STORES, current, digest, publish

SESSION = date(2026, 12, 9)
HIST_SRC = "gfex_native_settlement_black76_parity_atm_v1"
DCE = ("CN:DCE:M", "dce_src", "dce_method")
GFEX = ("CN:GFEX:PS", HIST_SRC, HIST_SRC)


def weekdays(first, last):
    day = first
    while day <= last:
        if day.weekday() < 5:
            yield day
        day += timedelta(days=1)


SESSIONS = [d.isoformat() for d in weekdays(date(2024, 12, 10), SESSION)]


def rows(path):
    with gzip.open(path, "rt") as f:
        return list(csv.DictReader(f))


def dump(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value))
    return path


@pytest.fixture
def home(tmp_path):
    """A published lake: DCE M missing three dates (one the session); GFEX PS only on the session."""
    tmp_path = tmp_path / "home"
    for name, filename in STORES.items():
        path = tmp_path / filename
        path.parent.mkdir(parents=True, exist_ok=True)
        with duckdb.connect(str(path)) as con:
            con.execute("CREATE TABLE sample(day DATE, value DOUBLE)")
            con.execute("INSERT INTO sample VALUES ('2026-01-02', 1)")
            if name == "reference":
                con.execute("CREATE TABLE calendar(venue VARCHAR, day DATE, is_open BOOLEAN, session VARCHAR)")
                con.executemany("INSERT INTO calendar VALUES ('CN',?,true,'full')",
                                [[d] for d in weekdays(date(2024, 6, 3), SESSION)])
                con.execute("INSERT INTO calendar VALUES ('CN','2026-12-12',false,NULL)")
            if name == "history":
                con.execute("CREATE TABLE iv_observations_v2(instrument_id VARCHAR, day DATE, datasource_tag VARCHAR,"
                            " method_id VARCHAR, iv_value DOUBLE, receipt_id VARCHAR, raw_sha256 VARCHAR)")
                skip = {SESSIONS[0], SESSIONS[300], SESSIONS[-1]}
                con.executemany("INSERT INTO iv_observations_v2 VALUES (?,?,?,?,0.2,'r-'||?,'h')",
                                [[DCE[0], d, DCE[1], DCE[2], d] for d in SESSIONS if d not in skip])
                con.execute("INSERT INTO iv_observations_v2 VALUES (?,?,?,?,0.3,'r-ps','h')",
                            [GFEX[0], SESSION, GFEX[1], GFEX[2]])
            if name == "cn":
                con.execute("CREATE TABLE source_receipts(receipt_id VARCHAR, provenance_status VARCHAR)")
                con.execute("INSERT INTO source_receipts VALUES ('rc-1','raw_checksum_verified')")
                con.execute("CREATE TABLE equity_daily(instrument_id VARCHAR, day DATE, venue VARCHAR, source VARCHAR,"
                            " adjustment VARCHAR, close DOUBLE, volume_native BIGINT, volume_unit VARCHAR,"
                            " receipt_reference VARCHAR)")
                con.execute("INSERT INTO equity_daily VALUES ('CN:SSE:ETF:510050','2026-12-09','SSE','bao','raw',"
                            "3.1,1000,'share','rc-1'),('CN:SSE:IDX:000300','2026-12-09','SSE','bao','raw',4000,NULL,NULL,'rc-1')")
    publish(tmp_path)
    return tmp_path


def stage_artifact(home, root, lane, table, query):
    folder = root / lane / "normalized"
    folder.mkdir(parents=True, exist_ok=True)
    parquet = folder / (table + ".parquet")
    with duckdb.connect() as con:
        con.execute(f"COPY ({query}) TO '{parquet}' (FORMAT parquet)")
    stage = dump(folder / "stage.json", {"artifacts": {table: {"path": str(parquet), "sha256": digest(parquet)}}})
    return {"file": str(stage), "sha256": digest(stage)}


@pytest.fixture
def delivery(home):
    root = home / "var/maintenance/market-catchup-cn-20261209"
    release = current(home)
    stages = {
        "iv-history": stage_artifact(home, root, "iv-history", "history.iv_observations_v2",
                                     f"SELECT '{DCE[0]}' instrument_id, DATE '{SESSIONS[1]}' AS day, '{DCE[1]}' datasource_tag,"
                                     f" '{DCE[2]}' method_id"),
        "bao": stage_artifact(home, root, "bao", "cn.equity_daily",
                              "SELECT * FROM (VALUES ('CN:SSE:ETF:510050',DATE '2026-12-09','SSE','bao','raw',3.1::DOUBLE,1000::BIGINT,"
                              "'share','rc-1'),('CN:SSE:IDX:000300',DATE '2026-12-09','SSE','bao','raw',4000::DOUBLE,NULL,NULL,'rc-1'))"
                              " t(instrument_id,day,venue,source,adjustment,close,volume_native,volume_unit,receipt_reference)"),
    }
    cert = dump(root / "publications/abc/certificate.json", {
        "release": release.id, "session": SESSION.isoformat(), "market": "CN", "source_stages": stages,
        "manifest_sha256": digest(release.root / "snapshots" / release.id / "manifest.json"), "whole_release": {"ok": True}})
    evidence = dump(root / "prior/evidence.json", {})
    # Previous delivery: two sessions per series, the later evidence is the default disposition.
    prior = root / "prior/closing-iv.csv.gz"
    with gzip.open(prior, "wt", newline="") as f:
        w = csv.DictWriter(f, ["market", "instrument", "source", "method", "evidence"])
        w.writeheader()
        for series in (DCE, GFEX):
            w.writerow({"market": "CN", "instrument": series[0], "source": series[1], "method": series[2], "evidence": "old"})
            w.writerow({"market": "CN", "instrument": series[0], "source": series[1], "method": series[2], "evidence": str(evidence)})
        w.writerow({"market": "US", "instrument": "A", "source": "x", "method": "y", "evidence": "z"})
    dump(root / "screener-iv-dce-fixed/status.json", {"unfilled": [{"product": "M", "reason": "dce_reason"}]})
    earlier = root / "prior/cn-instrument-dates.csv.gz"
    with gzip.open(earlier, "wt", newline="") as f:
        w = csv.DictWriter(f, ["instrument", "session", "source", "method", "disposition", "reason",
                               "receipt_or_audit", "additional_evidence"])
        w.writeheader()
        w.writerow({"instrument": DCE[0], "session": SESSIONS[300], "source": DCE[1], "method": DCE[2],
                        "disposition": "known_source_outcome", "reason": "why", "receipt_or_audit": "audit.json"})
        w.writerow({"instrument": GFEX[0], "session": SESSIONS[2], "source": GFEX[1], "method": GFEX[2],
                        "disposition": "documented_prelisting", "reason": "pre", "receipt_or_audit": "audit.json"})
        w.writerow({"instrument": DCE[0], "session": "2024-01-02", "source": DCE[1], "method": DCE[2],
                        "disposition": "outside_window", "reason": "", "receipt_or_audit": "audit.json"})
    trades = dump(root / "gfex-earlier-trade-dispositions/outcomes.json", {"source": HIST_SRC, "outcomes": [
        {"product": "PS", "day": SESSIONS[400], "outcome": ledger.GFEX_GAP_OUTCOMES[1], "full_roster_equal": True,
             "settlement_or_volume_disagreements": []},
        {"product": "PS", "day": SESSIONS[401], "outcome": ledger.GFEX_GAP_OUTCOMES[1], "full_roster_equal": False,
             "settlement_or_volume_disagreements": []}]})
    seasons = dump(root / "gfex-earlier-option-seasons/outcomes.json", {"archives": {
        "2024": {"state": ledger.VERIFIED_ARCHIVE, "products": {"LC": {"first_contract_date": "2024-01-02"}}},
        "2025": {"state": ledger.VERIFIED_ARCHIVE, "products": {"LC": {"first_contract_date": "2025-01-02"},
                                                                 "PS": {"first_contract_date": SESSIONS[5]}}}}})
    history = ledger.History(earlier_ledger=earlier, earlier_ledger_sha256=digest(earlier),
                             trade_dispositions=(trades,), option_seasons=seasons)
    roster = ledger.roster_from_ledger(prior)
    return {"home": home, "root": root, "cert": cert, "roster": roster, "history": history, "evidence": evidence}


def test_roster_from_ledger_keeps_market_and_latest_evidence(delivery):
    roster = delivery["roster"]
    assert [(r["instrument"], r["source"], r["method"]) for r in roster] == [DCE, GFEX]
    assert {r["evidence"] for r in roster} == {str(delivery["evidence"])}


def test_two_year_window_start():
    assert ledger.two_year_start(date(2026, 12, 9)) == date(2024, 12, 10)
    assert ledger.two_year_start(date(2028, 2, 29)) == date(2026, 3, 1)


def test_build_writes_session_history_and_cash_outcomes(delivery, tmp_path):
    d = delivery
    out = tmp_path / "out"
    cov = ledger.build(d["home"], d["root"], d["cert"], out, roster=d["roster"], history=d["history"],
                       evidence_reports=[("screener-iv-dce-fixed", "status.json"), ("absent", "status.json")])
    assert json.loads((out / "coverage.json").read_text()) == json.loads(json.dumps(cov, default=str))

    registered = {r["instrument"]: r for r in rows(out / "registered-IV.csv.gz")}
    assert registered[DCE[0]]["outcome"] == "dce_reason"
    assert registered[DCE[0]]["disposition_evidence"] == str(d["root"] / "screener-iv-dce-fixed/status.json")
    assert registered[GFEX[0]]["outcome"] == "published" and registered[GFEX[0]]["iv"] == "0.3"
    assert cov["counts"]["IV_outcomes"] == {"dce_reason": 1, "published": 1}

    gaps = {(r["instrument"], r["day"]): r for r in rows(out / "mainland-history-gaps.csv.gz")}
    assert gaps[DCE[0], SESSIONS[300]]["outcome"] == "known_source_outcome"
    assert gaps[DCE[0], SESSIONS[300]]["earlier_source_detail"] == "why"
    assert gaps[DCE[0], SESSIONS[0]]["outcome"] == "no_public_observation_for_registered_method"
    assert gaps[GFEX[0], SESSIONS[2]]["outcome"] == "documented_prelisting"  # earlier disposition kept
    assert gaps[GFEX[0], SESSIONS[2]]["source_disposition"] == str(d["history"].earlier_ledger)
    assert gaps[GFEX[0], SESSIONS[1]]["outcome"] == "before_first_contract_record_in_complete_exchange_annual_archives"
    assert gaps[GFEX[0], SESSIONS[400]]["outcome"] == ledger.GFEX_GAP_OUTCOMES[1]
    assert gaps[GFEX[0], SESSIONS[401]]["outcome"] == "no_public_observation_for_registered_method"
    assert (GFEX[0], SESSION.isoformat()) not in gaps
    assert gaps[DCE[0], SESSION.isoformat()]["outcome"] == "dce_reason"

    window = {r["instrument"]: r for r in rows(out / "mainland-window-coverage.csv.gz")}
    n = len(SESSIONS)
    assert window[DCE[0]] == {"instrument": DCE[0], "source": DCE[1], "method": DCE[2], "day": "2026-12-09",
                                  "first_252": SESSIONS[-252], "verified_252": "250", "required_252": "252",
                                  "first_2y": SESSIONS[0], "verified_2y": str(n - 3), "required_2y": str(n)}
    assert window[GFEX[0]]["verified_252"] == "1" and window[GFEX[0]]["verified_2y"] == "1"
    assert cov["counts"]["complete_registered_252"] == 0

    assert rows(out / "recovered-registered-history.csv.gz") == [{
        "instrument": DCE[0], "day": SESSIONS[1], "source": DCE[1], "method": DCE[2], "iv": "0.2", "receipt_id": "r-" + SESSIONS[1], "raw_sha256": "h"}]
    cash = rows(out / "mainland-cash-prices.csv.gz")
    assert [(r["instrument"], r["volume"], r["volume_unit"]) for r in cash] == [
        ("CN:SSE:ETF:510050", "1000", "share"), ("CN:SSE:IDX:000300", "", "")]
    assert cov["counts"]["cash_prices_by_source_stage"] == {"bao": 2}
    assert cov["files"]["screener-iv-dce-fixed"]["rows"] == 1 and "absent" not in cov["files"]

    # Deterministic bytes, and an intact existing coverage is returned unchanged.
    again = ledger.build(d["home"], d["root"], d["cert"], tmp_path / "again", roster=d["roster"], history=d["history"])
    for name in ("registered-IV", "mainland-history-gaps", "mainland-window-coverage"):
        assert again["files"][name]["sha256"] == cov["files"][name]["sha256"]
    assert ledger.build(d["home"], d["root"], d["cert"], out, roster=[], history=None) == json.loads(
        (out / "coverage.json").read_text())


def test_archive_repair_tenor_dispositions_carry_forward_without_its_lane(delivery, tmp_path):
    d = delivery
    record = dump(tmp_path / "tenor.json", {"verified": {"dates": {
        SESSIONS[10]: {"reason": "no_eligible_expiry", "eligible_series": []},
        SESSIONS[11]: {"reason": "no_eligible_expiry", "eligible_series": ["ps2506"]}}}})
    lane = dump(d["root"] / "gfex-ps-archive/outcomes.json", {"instrument": GFEX[0], "method": HIST_SRC, "dates": []}).parent
    history = ledger.History(earlier_ledger=d["history"].earlier_ledger, earlier_ledger_sha256=d["history"].earlier_ledger_sha256,
                             archive_repairs=(ledger.ArchiveRepair(lane, record, digest(record), "pairs"),))
    cov = ledger.build(d["home"], d["root"], d["cert"], tmp_path / "out", roster=d["roster"], history=history)
    gaps = {(r["instrument"], r["day"]): r for r in rows(tmp_path / "out/mainland-history-gaps.csv.gz")}
    assert gaps[GFEX[0], SESSIONS[10]]["outcome"] == ledger.GFEX_GAP_OUTCOMES[0]
    assert gaps[GFEX[0], SESSIONS[10]]["source_disposition"] == str(record)
    assert gaps[GFEX[0], SESSIONS[11]]["outcome"] == "no_public_observation_for_registered_method"
    assert "pairs" not in cov["files"] and "gfex-ps-archive" not in cov["files"]
    with pytest.raises(AssertionError):
        bad = ledger.History(earlier_ledger=history.earlier_ledger, earlier_ledger_sha256=history.earlier_ledger_sha256,
                             archive_repairs=(ledger.ArchiveRepair(lane, record, "0" * 64, "pairs"),))
        ledger.build(d["home"], d["root"], d["cert"], tmp_path / "bad", roster=d["roster"], history=bad)


def test_roster_must_be_unique_and_nonempty(delivery, tmp_path):
    d = delivery
    with pytest.raises(ValueError, match="duplicate"):
        ledger.build(d["home"], d["root"], d["cert"], tmp_path / "a", roster=d["roster"] * 2, history=d["history"])
    with pytest.raises(ValueError, match="empty"):
        ledger.build(d["home"], d["root"], d["cert"], tmp_path / "b", roster=[], history=d["history"])


def test_first_contract_dates_need_contiguous_verified_archives(tmp_path):
    sessions = ["2024-12-10", "2026-12-09"]
    def archives(value):
        return dump(tmp_path / "s.json", {"archives": value})
    full = {"2024": {"state": ledger.VERIFIED_ARCHIVE, "products": {"LC": {"first_contract_date": "2024-01-02"},
                                                                     "PS": {"first_contract_date": "2024-12-27"}}},
            "2025": {"state": ledger.VERIFIED_ARCHIVE, "products": {"PS": {"first_contract_date": "2025-01-02"},
                                                                     "PD": {"first_contract_date": "2025-11-28"}}}}
    assert ledger._first_contract_dates(archives(full), sessions) == {"PS": "2024-12-27", "PD": "2025-11-28"}
    assert ledger._first_contract_dates(archives({"2025": full["2025"]}), sessions) == {}
    assert ledger._first_contract_dates(archives({**full, "2025": {**full["2025"], "state": "partial"}}), sessions) == {}


def test_evidence_reports_from_coverage_skips_derived(tmp_path):
    lane = tmp_path / "dce-initial-series-tenors"
    cov = dump(tmp_path / "coverage.json", {"files": {
        "registered-IV": {"path": str(tmp_path / "out/registered-IV.csv.gz")},
        "gfex-sina-current-terms": {"path": str(tmp_path / "gfex-sina-current-terms/status.json")},
        "sina-posted-etf-cash-status": {"path": str(tmp_path / "sina-posted-etf-cash/status.json")},
        "dce-initial-series-tenors": {"path": str(lane / "outcomes.json")}}})
    history = ledger.History(earlier_ledger=None, earlier_ledger_sha256=None, tenor_lanes=(lane,))
    assert ledger.evidence_reports_from_coverage(cov, history) == [("gfex-sina-current-terms", "status.json")]
