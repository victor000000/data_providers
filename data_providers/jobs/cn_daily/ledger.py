"""Mainland instrument-date outcome ledger written after a verified CN release.

Port of the mainland parts of ``.local/market-dec09-delivery-ledger.py`` (and the ETF part it
delegated to ``.local/market-dec09-listed-etf-ledger.py``). Given a release certificate from
``deliver``, the ledger records, for every registered (instrument, source, method) series:

* ``registered-IV``: the session outcome (published value or the dated source disposition);
* ``mainland-history-gaps`` / ``mainland-window-coverage``: every missing or conflicting date in
  the 252-session and two-calendar-year windows, with its carried source disposition;
* ``recovered-registered-history``: earlier dates newly published by this release's stages;
* ``mainland-cash-prices`` / ``BaoStock-ETF-requests``: the session's cash closes per stage;
* ``mainland-ETF-exchange-totals`` / ``mainland-ETF-option-contracts``: exchange ETF option
  totals and per-contract trade, quote, vendor-model and following-settlement outcomes;

plus checksummed references to the session lanes' own outcome reports, in ``coverage.json``.

Every input is explicit. The registered roster is the previous delivery's mainland series
(``roster_from_ledger``). Historical repairs (the earlier screener disposition ledger, the DCE
initial-series tenor proofs, the GFEX archive pair recoveries and their tenor classification,
the GFEX trade-disposition and option-season audits) are carried in a ``History`` value rather
than code constants, so the same evidence keeps applying to later sessions while it remains
inside the windows.
"""
import csv
import gzip
import io
from collections import Counter, defaultdict
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from pathlib import Path

from data_providers import lake

from .run import read, save

REGISTERED_252 = 252
NO_OBSERVATION = "no_verified_observation_on_registered_method"
GFEX_GAP_OUTCOMES = ("no_verified_expiry_within_registered_1_to_75_day_range",
                     "no_pair_traded_at_the_same_verified_strike_and_expiry")
VERIFIED_ARCHIVE = "verified_full_annual_option_archive"
POSTED_RECOVERY_PREFIXES = ("sse-posted-issue-recovery-", "szse-posted-issue-recovery-")
# Session lanes whose own reports are attached when the release certificate names them.
ETF_REPORT_LANES = ("szse-posted-primary-risk", "etf-posted-contracts-and-volumes", "etf-contract-closing-quotes",
                    "sina-listed-etf-options", "szse-following-contract-directory", "sina-posted-etf-cash",
                    "sina-posted-etf-forward")
ETF_REPORT_FILES = ("outcomes.json", "source-readback.json", "status.json", "previous-ledger-correction.json")


@dataclass(frozen=True)
class ArchiveRepair:
    """A retained archive recovery lane (e.g. GFEX PS 2025 pairs) with its tenor classification.

    ``lane_dir`` holds ``outcomes.json`` (the recovered dated selections) and
    ``source-readback.json``. ``tenor_record`` is the verified tenor classification whose
    ``no_eligible_expiry`` dates without eligible series are dispositioned for every session that
    still has them inside the window.
    """
    lane_dir: Path
    tenor_record: Path
    tenor_record_sha256: str
    pairs_name: str                           # ledger file for the recovered pairs


@dataclass(frozen=True)
class History:
    """Historical-repair evidence carried forward from the prior delivery."""
    earlier_ledger: Path                      # screener cn-instrument-dates.csv.gz
    earlier_ledger_sha256: str
    tenor_lanes: tuple = ()                   # dirs with outcomes.json {'families','dates'}
    archive_repairs: tuple = ()               # ArchiveRepair values
    trade_dispositions: tuple = ()            # GFEX earlier trade-disposition outcome files
    option_seasons: Path | None = None        # GFEX annual option-archive audit


def digest(path):
    return lake.digest(Path(path))


def csv_rows(path):
    path = Path(path)
    with (gzip.open(path, "rt") if path.suffix == ".gz" else path.open(newline="")) as f:
        return list(csv.DictReader(f))


def write(folder, name, rows):
    """Write ``rows`` as a deterministic gzip CSV (mtime 0, no embedded filename)."""
    path = Path(folder) / (name + ".csv.gz")
    tmp = path.with_suffix(".pending")
    if not rows:
        raise ValueError(f"{name}: no rows to write")
    with tmp.open("wb") as fd, gzip.GzipFile(fileobj=fd, mode="wb", filename="", mtime=0) as zipped, \
            io.TextIOWrapper(zipped, newline="") as stream:
        writer = csv.DictWriter(stream, list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)
    tmp.replace(path)
    return {"path": str(path), "rows": len(rows), "sha256": digest(path)}


def roster_from_ledger(path, market="CN"):
    """The registered series of a prior delivery's ``closing-iv.csv.gz`` for ``market``.

    Returns ``[{instrument, source, method, evidence}]`` in first-seen order; the evidence of the
    last row of each series (its latest session) is the default disposition evidence.
    """
    series = {}
    for row in csv_rows(path):
        if row["market"] == market:
            series[row["instrument"], row["source"], row["method"]] = row.get("evidence", "")
    return [{"instrument": i, "source": s, "method": m, "evidence": e} for (i, s, m), e in series.items()]


def two_year_start(session):
    """First calendar day of the window (session minus two years, session]."""
    try:
        back = session.replace(year=session.year - 2)
    except ValueError:  # 29 February
        back = session.replace(year=session.year - 2, day=28)
    return back + timedelta(days=1)


def window_sessions(snapshot, db, session):
    rows = db.execute("SELECT DISTINCT day::varchar FROM (" + snapshot.query("reference", "calendar") +
                      ") WHERE venue='CN' AND is_open AND day BETWEEN ? AND ? ORDER BY 1",
                      [two_year_start(session), session]).fetchall()
    sessions = [r[0] for r in rows]
    if len(sessions) < REGISTERED_252 or sessions[-1] != session.isoformat():
        raise ValueError(f"reference calendar has {len(sessions)} CN sessions ending {sessions[-1:]}"
                         f" in the two years to {session}")
    return sessions


def posted_etf_dispositions(root, proofs):
    posted = {}
    for lane, proof in proofs.items():
        if not lane.startswith(POSTED_RECOVERY_PREFIXES) and lane != "szse-posted-primary-risk":
            continue
        assert digest(proof["file"]) == proof["sha256"]
        audit = root / lane / "outcomes.json"
        data = read(audit)
        if lane.startswith("sse-"):
            for r in data["outcomes"]:
                posted["sse", r["product"]] = (r["outcome"], str(audit))
            continue
        note = data.get("originals", {}).get("dated_json")
        if not note:
            continue
        control = read(note)
        if not control.get("publication_signal"):
            continue
        signal = Path(control["publication_signal"])
        assert digest(signal) == control["publication_signal_sha256"]
        report, = read(signal)
        day = control["parameters"]["txtSearchDate"]
        assert report["metadata"]["catalogid"] == "option_hyfxzb" and report["data"]
        reported = report["metadata"]["subname"]
        assert reported >= day
        outcome = data["outcome"]
        if outcome == "protected_transport_failure":
            assert control["state"] == outcome or "workbook" in data["originals"]
        posted["szse", "*"] = (f"latest_native_issue_{reported}_dated_report_{outcome}", str(audit))
    return posted


def mainland_dispositions(root, requested, proofs):
    """Replace the default session disposition with the session lanes' own outcomes."""
    details = {}
    posted = posted_etf_dispositions(root, proofs)
    for name, key in [("screener-iv-dce-fixed", "unfilled"), ("screener-iv-dce-adaptive", "held"),
                      ("screener-iv-dce-extended", "held"), ("screener-iv-dce-posted", "held")]:
        p = root / name / "status.json"
        if p.exists():
            for item in read(p)[key]:
                details["CN:DCE:" + item["product"]] = (item["reason"], str(p))
    for name in ("screener-gfex-sina-history", "screener-gfex-sina-posted"):
        p = root / name / "status.json"
        if p.exists():
            for row in read(p)["checked_grids"]:
                if row["unavailable"] or row["different_native_volume"]:
                    details["CN:GFEX:" + row["product"]] = (
                        (f"{row['retained_matches']}_of_{row['total_eligible_traded']}"
                        "_eligible_contracts_match_registered_Sina_volume"), str(p))
    for key in requested:
        venue = key[0].split(":")[1].lower()
        if key[0] in details:
            requested[key] = details[key[0]]
        elif venue in ("sse", "szse"):
            outcome = posted.get((venue, key[0].split(":")[-1]), posted.get((venue, "*")))
            if outcome:
                requested[key] = outcome
                continue
            latest = root / "etf-risk-latest-issues/outcomes.json"
            if latest.is_file():
                report = read(latest)["sources"][venue]
                alternate = root / ("sse-current-product-iv" if venue == "sse" else "szse-current-mirror-risk") / "outcomes.json"
                if alternate.is_file() and report["state"] == "latest_native_issue_precedes_requested_date":
                    named = read(alternate)
                    if venue == "sse":
                        empty = any(x["product"] == key[0].split(":")[-1] and x["outcome"] == "native_name_query_empty"
                                    for x in named.get("outcomes", []))
                    else:
                        empty = named.get("outcome") == "official_dated_risk_query_empty"
                    if empty:
                        requested[key] = ("dated_exchange_report_empty_latest_issue_" + report["reported_dates"][-1], str(latest))
                        continue
            directory = root / ("screener-" + venue + "-risk-posted")
            status = directory / "continuation-status.json"
            valid = directory / "validation.json"
            if status.exists():
                state = read(status)["state"]
                if state in ("retained_workbook", "downloaded_validated"):
                    state = "no_qualified_pair_with_verified_contract_terms"
                requested[key] = (state, str(valid if valid.is_file() else status))
            else:
                early = root / ("screener-" + venue + "-risk") / "validation.json"
                requested[key] = (read(early)["held_dates"].get(key[1], "no_verified_selection"), str(early))


def _earlier_rows(history, roster, first):
    """Non-published rows of the earlier screener ledger inside the window, keyed by series-date."""
    path = Path(history.earlier_ledger)
    assert digest(path) == history.earlier_ledger_sha256
    rows, outcomes = {}, {}
    for r in csv_rows(path):
        i, d, src, meth = r["instrument"], r["session"], r["source"], r["method"]
        if (i, src, meth) not in roster or d < first or r["disposition"] == "published_verified":
            continue
        key = i, d, src, meth
        assert key not in rows and r["receipt_or_audit"]
        rows[key] = r
        outcomes[key] = (r["disposition"], str(path))
    return rows, outcomes


def _first_contract_dates(seasons, sessions):
    """Products first listed inside complete exchange annual archives, with that first date.

    Archives must all be verified and form contiguous years starting no later than the window.
    A product whose first record equals the earliest archive's first record was already listed
    when the archives begin, so no pre-listing boundary is known for it.
    """
    annual = read(seasons)["archives"]
    years = sorted(int(y) for y in annual)
    if not years or years != list(range(years[0], years[-1] + 1)) or years[0] > int(sessions[0][:4]):
        return {}
    if not all(r["state"] == VERIFIED_ARCHIVE for r in annual.values()):
        return {}
    opening = min(v["first_contract_date"] for v in annual[str(years[0])]["products"].values())
    firsts = {}
    for issue in annual.values():
        for product, v in issue["products"].items():
            firsts[product] = min(firsts.get(product, v["first_contract_date"]), v["first_contract_date"])
    return {p: d for p, d in firsts.items() if d > opening}


def mainland_history(root, folder, snapshot, db, session, requested, cert, history, files, counts):
    ds = session.isoformat()
    sessions = window_sessions(snapshot, db, session)
    first_252 = sessions[-REGISTERED_252]
    roster = sorted({(i, source, method) for i, _, source, method in requested})
    values = defaultdict(set)
    for i, d, src, meth, v in db.execute(
            "SELECT instrument_id,day::VARCHAR,datasource_tag,method_id,iv_value FROM (" +
            snapshot.query("history", "iv_observations_v2") + ") WHERE day BETWEEN ? AND ? AND instrument_id=ANY(?)"
            " AND iv_value>0 AND isfinite(iv_value)", [sessions[0], ds, [v[0] for v in roster]]).fetchall():
        values[i, src, meth, d].add(v)
    prior_rows, prior_outcomes = _earlier_rows(history, roster, sessions[0])

    for precious in history.trade_dispositions:
        data = read(precious)
        for r in data["outcomes"]:
            if r["full_roster_equal"] and not r["settlement_or_volume_disagreements"] and r["outcome"] in GFEX_GAP_OUTCOMES:
                prior_outcomes["CN:GFEX:" + r["product"], r["day"], data["source"], data["source"]] = (r["outcome"], str(precious))

    for lane_dir in map(Path, history.tenor_lanes):
        path = lane_dir / "outcomes.json"
        scoped = read(path)
        receipts = {rid for v in scoped["families"].values() for rid in v["receipts"]}
        published = {rid for rid, in db.execute(
            "SELECT receipt_id FROM (" + snapshot.query("cn", "source_receipts") +
            ") WHERE receipt_id=ANY(?) AND provenance_status='raw_checksum_verified'", [sorted(receipts)]).fetchall()}
        assert published == receipts, (lane_dir.name, sorted(receipts - published))
        for r in scoped["dates"]:
            if r["day"] < sessions[0]:
                continue
            key = r["instrument"], r["day"], r["source"], r["method"]
            assert key in prior_rows and r["shortest_tenor_days"] > 120
            prior_outcomes[key] = (r["state"], str(path))
        if lane_dir.name in cert["source_stages"]:
            files[lane_dir.name] = {"path": str(path), "sha256": digest(path), "rows": len(scoped["dates"])}

    for repair in history.archive_repairs:
        lane_dir = Path(repair.lane_dir)
        lane = lane_dir.name
        ps = lane_dir / "outcomes.json"
        evidence = read(ps)
        instrument, source = evidence["instrument"], evidence["method"]
        assert digest(repair.tenor_record) == repair.tenor_record_sha256
        linked = evidence.get("eligible_series_file")
        if linked:
            assert digest(linked) == evidence["eligible_series_sha256"]
            assert read(linked)["classification_sha256"] == repair.tenor_record_sha256
        term_days = read(repair.tenor_record)["verified"]["dates"]
        for d, input_row in term_days.items():
            if input_row["reason"] == "no_eligible_expiry" and not input_row["eligible_series"]:
                prior_outcomes[instrument, d, source, source] = (GFEX_GAP_OUTCOMES[0], str(repair.tenor_record))
        if lane not in cert["source_stages"]:
            continue
        selected = []
        for row in evidence["dates"]:
            d = row["day"]
            proof = Path(row["selection"])
            assert term_days[d]["eligible_series"] and digest(proof) == row["sha256"]
            assert values[instrument, source, source, d] == {row["iv"]}
            pair = read(proof)
            choice = pair["selected"]
            assert choice == row["choice"] and choice["iv"] == row["iv"]
            selected.append({"instrument": instrument, "day": d, "source": source, "method": source, "iv": row["iv"],
                                 "expiry": choice["expiry"], "strike": choice["strike"], "call": choice["contracts"][0],
                                 "put": choice["contracts"][1], "call_settlement": choice["settlements"][0],
                                 "put_settlement": choice["settlements"][1], "eligible_contracts": row["eligible_grid"],
                                 "all_contracts": row["contracts"], "month_volume": pair["selected_month_volume"],
                                 "source_receipt": pair["input_bar_receipt_id"], "selection": str(proof),
                                 "selection_sha256": row["sha256"]})
        assert len(selected) == len({v["day"] for v in selected}) == evidence.get("sessions", len(selected))
        files[repair.pairs_name] = write(folder, repair.pairs_name, selected)
        files[lane] = {"path": str(ps), "sha256": digest(ps), "rows": len(selected)}
        comparison = lane_dir / "source-readback.json"
        audit = read(comparison)
        assert audit["stage_sha256"] == cert["source_stages"][lane]["sha256"] and audit["source_outcomes_sha256"] == digest(ps)
        assert audit["identical_selections"] == len(selected)
        files[lane + "-source-readback"] = {"path": str(comparison), "sha256": digest(comparison), "rows": len(selected)}

    if history.option_seasons and Path(history.option_seasons).is_file():
        seasons = Path(history.option_seasons)
        for product, initial in sorted(_first_contract_dates(seasons, sessions).items()):
            for i, src, meth in roster:
                if i == "CN:GFEX:" + product:
                    for d in sessions:
                        if d < initial and prior_rows.get((i, d, src, meth), {}).get("disposition") != "documented_prelisting":
                            prior_outcomes[i, d, src, meth] = (
                                "before_first_contract_record_in_complete_exchange_annual_archives", str(seasons))

    missing, coverage = [], []
    for i, src, meth in roster:
        gaps = []
        for d in sessions:
            vv = values.get((i, src, meth, d), set())
            if len(vv) == 1:
                continue
            state = "no_public_observation_for_registered_method" if not vv else "conflicting_published_values"
            proof = ""
            if (i, d, src, meth) in prior_outcomes and not vv:
                state, proof = prior_outcomes[i, d, src, meth]
            if d == ds:
                state, proof = requested[i, d, src, meth]
            earlier = prior_rows.get((i, d, src, meth), {})
            missing.append({"instrument": i, "day": d, "source": src, "method": meth, "outcome": state, "source_disposition": proof,
                                "earlier_source_detail": earlier.get("reason", ""),
                                "earlier_receipt_or_audit": earlier.get("receipt_or_audit", ""),
                                "earlier_additional_evidence": earlier.get("additional_evidence", "")})
            gaps.append(d)
        short = sum(d >= first_252 for d in gaps)
        coverage.append({"instrument": i, "source": src, "method": meth, "day": ds, "first_252": first_252,
                             "verified_252": REGISTERED_252 - short, "required_252": REGISTERED_252, "first_2y": sessions[0],
                             "verified_2y": len(sessions) - len(gaps), "required_2y": len(sessions)})
    files["mainland-history-gaps"] = write(folder, "mainland-history-gaps", missing)
    files["mainland-window-coverage"] = write(folder, "mainland-window-coverage", coverage)
    counts["complete_registered_252"] = sum(r["verified_252"] == REGISTERED_252 for r in coverage)
    counts["complete_registered_two_year"] = sum(r["verified_2y"] == len(sessions) for r in coverage)
    counts["historical_gap_dispositions"] = dict(Counter(r["outcome"] for r in missing))

    updated = set()
    for lane, entry in cert["source_stages"].items():
        art = read(entry["file"])["artifacts"].get("history.iv_observations_v2")
        if not art:
            continue
        assert digest(art["path"]) == art["sha256"]
        for key in db.execute("SELECT instrument_id,day::varchar,datasource_tag,method_id FROM read_parquet(?) WHERE day<?",
                              [art["path"], ds]).fetchall():
            if (key[0], key[2], key[3]) in roster:
                updated.add(key)
    if updated:
        db.execute("CREATE OR REPLACE TEMP TABLE recovery_keys(instrument VARCHAR,day DATE,source VARCHAR,method VARCHAR)")
        db.executemany("INSERT INTO recovery_keys VALUES (?,?,?,?)", sorted(updated))
        observed = db.execute(
            "SELECT k.instrument,k.day::varchar,k.source,k.method,o.iv_value,o.receipt_id,o.raw_sha256 FROM recovery_keys k JOIN (" +
            snapshot.query("history", "iv_observations_v2") + ") o ON o.instrument_id=k.instrument AND o.day=k.day"
            " AND o.datasource_tag=k.source AND o.method_id=k.method ORDER BY 1,2,3,4").fetchall()
        assert len(observed) == len(updated)
        files["recovered-registered-history"] = write(folder, "recovered-registered-history", [
            dict(zip(("instrument", "day", "source", "method", "iv", "receipt_id", "raw_sha256"), v)) for v in observed])
        counts["historical_registered_IVs_recovered"] = len(updated)


def mainland_cash(root, folder, snapshot, db, ds, cert, files, counts):
    sources, supported = {}, {}
    for lane, info in cert["source_stages"].items():
        art = read(info["file"])["artifacts"].get("cn.equity_daily")
        if not art:
            continue
        assert digest(art["path"]) == art["sha256"]
        native = db.execute("SELECT instrument_id,venue,source,adjustment,close,volume_native,volume_unit,receipt_reference"
                            " FROM read_parquet(?) WHERE day=?", [art["path"], ds]).fetchall()
        for identity, venue, src, adj, close, vol, unit, rid in native:
            k = (identity, src, adj)
            v = (venue, close, vol, unit, rid)
            assert k not in sources or sources[k] == v
            sources[k] = v
        supported[lane] = len(native)
    observed = db.execute("SELECT instrument_id,source,adjustment,venue,close,volume_native,volume_unit,receipt_reference FROM (" +
                          snapshot.query("cn", "equity_daily") + ") WHERE day=?", [ds]).fetchall()
    public = {tuple(r[:3]): tuple(r[3:]) for r in observed}
    assert all(public.get(k) == v for k, v in sources.items())
    confirmed = [{"instrument": i, "source": src, "adjustment": adj, "day": ds, "venue": v[0], "close": v[1],
                      "volume": v[2] if v[2] is not None else "", "volume_unit": v[3] or "", "receipt": v[4]}
                 for (i, src, adj), v in sorted(sources.items())]
    if confirmed:
        files["mainland-cash-prices"] = write(folder, "mainland-cash-prices", confirmed)
    counts["cash_prices_by_source_stage"] = supported
    if "baostock-cash-etfs" in cert["source_stages"]:
        src = "baostock_etf_daily"
        raw = read(root / "baostock-cash-etfs/status.json")
        decisions = []
        for name, obs in sorted(raw["per_request"].items()):
            adj, ex, code = name.split("-")
            instrument = "CN:" + {"sh": "SSE", "sz": "SZSE"}[ex] + ":ETF:" + code
            v = sources.get((instrument, src, adj))
            assert bool(ds in obs.get("days", [])) == bool(v)
            decisions.append({"instrument": instrument, "day": ds, "adjustment": adj, "source": src,
                                  "outcome": "published" if v else obs.get("source_conditions", {}).get(
                                      ds, "native_source_returned_no_qualified_bar"),
                                  "receipt": obs.get("receipt", "")})
        files["BaoStock-ETF-requests"] = write(folder, "BaoStock-ETF-requests", decisions)
        counts["BaoStock_ETF_outcomes"] = dict(Counter(r["outcome"] for r in decisions))


def listed_etf(root, folder, snapshot, db, cert, files, counts):
    """Exchange ETF option totals and per-contract outcomes (legacy market-dec09-listed-etf-ledger)."""
    proofs = cert["source_stages"]
    if "etf-posted-contracts-and-volumes" not in proofs:
        return
    ds = cert["session"]
    flow = db.execute("SELECT source,underlying,call_vol,put_vol,call_oi,put_oi FROM (" +
                      snapshot.query("cn", "option_flow_daily") + ") WHERE day=? AND source IN "
                      "('sse_official_etf_option_daily_totals','szse_official_etf_option_daily_totals') ORDER BY underlying",
                      [ds]).fetchall()
    expected = read(root / "etf-posted-contracts-and-volumes/outcomes.json")["totals"]
    result, totals = [], {}
    for source, identity, cv, pv, co, po in flow:
        _, venue, _, fund = identity.split(":")
        assert source == venue.lower() + "_official_etf_option_daily_totals"
        totals[fund, "C"] = int(cv)
        totals[fund, "P"] = int(pv)
        result.append({"day": ds, "venue": venue, "instrument": identity, "call_volume": int(cv), "put_volume": int(pv),
                           "call_open_interest": int(co), "put_open_interest": int(po), "source": source,
                           "receipt_id": expected[venue]["receipt_id"]})
    assert len(totals) == 2 * len(result) and len(result) == sum(rec["families"] for rec in expected.values())
    for venue, rec in expected.items():
        group = [r for r in result if r["venue"] == venue]
        assert len(group) == rec["families"] and all(sum(r[key] for r in group) == rec[key] for key in
                                                     ("call_volume", "put_volume", "call_open_interest", "put_open_interest"))
    files["mainland-ETF-exchange-totals"] = write(folder, "mainland-ETF-exchange-totals", result)
    counts["mainland_ETF_option_volume_contracts"] = sum(totals.values())
    if not {"sina-listed-etf-options", "etf-contract-closing-quotes", "szse-following-contract-directory"} <= proofs.keys():
        return
    trade = read(root / "etf-contract-closing-quotes/outcomes.json")["dispositions"]
    quotes = read(root / "sina-listed-etf-options/outcomes.json")["contract_outcomes"]
    next_directory = read(root / "szse-following-contract-directory/outcomes.json")
    memberships = db.execute("SELECT exchange_contract_id,venue,contract_code,underlying,call_put,expiry,source_receipt FROM (" +
                             snapshot.query("cn", "option_contract_snapshots") + ") WHERE report_date=? AND source IN "
                             "('sse_current_contract_report_v1','szse_current_contract_report_v1') ORDER BY exchange_contract_id",
                             [ds]).fetchall()
    published_bars = {k: (close, int(qty)) for k, close, qty in db.execute(
        "SELECT contract,close,volume FROM (" + snapshot.query("cn", "option_bars") +
        ") WHERE day=? AND source='eastmoney_cn_etf_option_close_snapshot_v1'", [ds]).fetchall()}
    quote_tag, risk_tag = "sina_cn_etf_option_reported_quote_v1", "sina_cn_etf_option_vendor_risk_v1"
    actual_quotes = {k: ts for k, ts in db.execute(
        "SELECT contract,ts_utc FROM (" + snapshot.query("cn", "option_quotes") +
        ") WHERE source=? AND timezone('Asia/Shanghai',timezone('UTC',ts_utc))::DATE=?", [quote_tag, ds]).fetchall()}
    risks = {k: rid for k, rid in db.execute(
        "SELECT contract,receipt_id FROM (" + snapshot.query("cn", "option_risk_daily") + ") WHERE source=? AND day=?",
        [risk_tag, ds]).fetchall()}
    settles = {r[0]: r[1:] for r in db.execute(
        "SELECT contract,settlement,receipt_id,membership_receipt_id FROM (" + snapshot.query("cn", "option_prior_settlements") +
        ") WHERE source='szse_current_contract_report_v1' AND day=? AND report_day=?",
        [ds, next_directory["report_day"]]).fetchall()}
    subsequent = {r[0]: r[1:] for r in db.execute(
        "SELECT exchange_contract_id,previous_settlement,previous_settlement_date,open_interest FROM (" +
        snapshot.query("cn", "option_contract_snapshots") + ") WHERE source='szse_current_contract_report_v1' AND report_date=?",
        [next_directory["report_day"]]).fetchall()}
    assert {r[0] for r in memberships} == set(trade) == set(quotes)
    assert len(memberships) == len(trade) and set(settles) == set(next_directory["outcomes"]) == set(subsequent)
    eligible_quotes = {k for k, v in quotes.items() if quote_tag in v["sources"]}
    eligible_risks = {k for k, v in quotes.items() if risk_tag in v["sources"]}
    assert actual_quotes.keys() == eligible_quotes and risks.keys() == eligible_risks
    outcomes, by_right = [], Counter()
    for sec, venue, code, under, side, expiry, term_id in memberships:
        fund = under[-6:]
        a = quotes[sec]
        assert a["volume_matches"] and (sec in published_bars) == (a["volume"] > 0) == (trade[sec] == "trade_bar")
        close, qty = published_bars.get(sec, ("", 0))
        assert qty == a["volume"]
        by_right[fund, side] += qty
        if sec in actual_quotes:
            assert actual_quotes[sec] == datetime.fromisoformat(a["source_time"]).astimezone(UTC).replace(tzinfo=None)
        value = interest = reported = source_receipt = ""
        if sec in settles:
            value, source_receipt, membership = settles[sec]
            src = next_directory["outcomes"][sec]
            before, before_day, interest = subsequent[sec]
            assert value == Decimal(src["reported_previous_settlement"]) == Decimal(str(before))
            assert before_day == date.fromisoformat(ds) and interest == src["directory_open_interest"]
            assert term_id == membership == src["membership_receipt"] and source_receipt == next_directory["directory_receipt"]
            reported = next_directory["report_day"]
        outcomes.append({"day": ds, "venue": venue, "fund": fund, "contract": sec, "trading_code": code, "expiry": str(expiry), "side": side,
                             "membership_receipt": term_id,
                             "trade_outcome": "published_trade_bar" if qty else "confirmed_zero_trades",
                             "volume_contracts": qty, "last_traded_close": close,
                             "quote_utc": actual_quotes[sec].isoformat() + "Z" if sec in actual_quotes else "",
                             "vendor_model_receipt": risks.get(sec, ""), "following_report_date": reported,
                             "reported_previous_settlement": value, "following_directory_open_interest": interest,
                             "following_directory_receipt": source_receipt})
    assert by_right == totals
    files["mainland-ETF-option-contracts"] = write(folder, "mainland-ETF-option-contracts", outcomes)
    counts.update(ETF_listed_contracts=len(memberships), ETF_traded_contracts=len(published_bars),
                  ETF_contracts_with_zero_trades=len(trade) - len(published_bars),
                  ETF_timestamped_vendor_quotes=len(actual_quotes), ETF_vendor_contract_models=len(risks),
                  SZSE_confirmed_previous_settlements=len(settles))


def _check_existing(index, cert):
    old = read(index)
    assert old["manifest_sha256"] == cert["manifest_sha256"]
    assert all(Path(f["path"]).is_file() and digest(f["path"]) == f["sha256"] for f in old["files"].values())
    return old


def evidence_reports_from_coverage(coverage, history=None):
    """The session-lane reports a prior ``coverage.json`` attached under their lane name.

    Returns ``[(lane, filename)]`` for entries keyed by the lane folder that holds them, except
    the ledger tables and the ``history`` repair lanes, which this module derives itself.
    """
    derived = set()
    if history is not None:
        derived = {Path(p).name for p in history.tenor_lanes} | {Path(r.lane_dir).name for r in history.archive_repairs}
    entries = []
    for key, entry in read(coverage)["files"].items():
        path = Path(entry["path"])
        if path.parent.name == key and not path.name.endswith(".csv.gz") and key not in derived:
            entries.append((key, path.name))
    return entries


def build(home, root, certificate_path, out_dir, *, roster, history=None, evidence_reports=()):
    """Write the mainland instrument-date outcome ledger for a verified CN release.

    ``roster`` lists the registered series (``{instrument, source, method, evidence}``, e.g. from
    ``roster_from_ledger`` over the previous delivery). ``history`` carries the historical-repair
    evidence; without it, history gaps keep only the default dispositions. Returns the
    ``coverage.json`` document, which is also written to ``out_dir``. An existing, intact
    coverage for the same manifest is returned unchanged.
    """
    root, out_dir = Path(root), Path(out_dir)
    cert = read(certificate_path)
    if cert["market"] != "CN":
        raise ValueError(f"not a mainland certificate: {cert['market']}")
    session = date.fromisoformat(cert["session"])
    ds = session.isoformat()
    proofs = cert["source_stages"]
    snapshot = lake.Release(home, cert["release"])
    out_dir.mkdir(parents=True, exist_ok=True)
    index = out_dir / "coverage.json"
    if index.is_file():
        return _check_existing(index, cert)
    assert digest(snapshot.root / "snapshots" / snapshot.id / "manifest.json") == cert["manifest_sha256"]
    assert cert["whole_release"]["ok"]
    history = history or History(earlier_ledger=None, earlier_ledger_sha256=None)

    requested = {}
    for row in roster:
        key = row["instrument"], ds, row["source"], row["method"]
        if key in requested:
            raise ValueError(f"duplicate registered series {key}")
        requested[key] = (NO_OBSERVATION, row.get("evidence", ""))
    if not requested:
        raise ValueError("empty registered roster")
    mainland_dispositions(root, requested, proofs)

    files, counts = {}, {}
    with lake.configured_connection() as db:
        rows = db.execute("SELECT instrument_id,day::varchar,datasource_tag,method_id,iv_value,receipt_id,raw_sha256 FROM (" +
                          snapshot.query("history", "iv_observations_v2") + ") WHERE day=ANY(?::DATE[]) AND instrument_id=ANY(?)"
                          " AND iv_value>0 AND isfinite(iv_value)",
                          [sorted({k[1] for k in requested}), sorted({k[0] for k in requested})]).fetchall()
        observed = {tuple(r[:4]): r[4:] for r in rows}
        ledger = []
        for key, (why, evidence) in sorted(requested.items()):
            v = observed.get(key)
            iid, d, tag, meth = key
            ledger.append({"instrument": iid, "day": d, "source": tag, "method": meth, "outcome": "published" if v else why,
                               "iv": v[0] if v else "", "receipt_id": v[1] if v else "", "raw_sha256": v[2] if v else "",
                               "disposition_evidence": "" if v else evidence})
        files["registered-IV"] = write(out_dir, "registered-IV", ledger)
        counts["IV_outcomes"] = dict(Counter(r["outcome"] for r in ledger))
        counts["registered_IV_closes"] = sum(r["outcome"] == "published" for r in ledger)
        assert all(r["disposition_evidence"] and Path(r["disposition_evidence"]).is_file()
                   for r in ledger if r["outcome"] != "published")
        if history.earlier_ledger is not None:
            mainland_history(root, out_dir, snapshot, db, session, requested, cert, history, files, counts)
        mainland_cash(root, out_dir, snapshot, db, ds, cert, files, counts)
        listed_etf(root, out_dir, snapshot, db, cert, files, counts)
    for lane in proofs:
        if lane.startswith(POSTED_RECOVERY_PREFIXES) or lane in ETF_REPORT_LANES:
            for filename in ETF_REPORT_FILES:
                report = root / lane / filename
                if report.is_file():
                    files[lane + "-" + report.stem] = {"path": str(report), "sha256": digest(report), "rows": 1}
    for name, filename in evidence_reports:
        report = root / name / filename
        if report.is_file():
            value = read(report)
            files[name] = {"path": str(report), "sha256": digest(report), "rows": len(value) if isinstance(value, list) else 1}
    coverage = {"release": snapshot.id, "session": ds, "market": cert["market"], "manifest_sha256": cert["manifest_sha256"],
                    "files": files, "counts": counts}
    save(index, coverage)
    return coverage
