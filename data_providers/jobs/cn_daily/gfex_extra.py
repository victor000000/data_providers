"""Guangzhou (GFEX) lanes beyond the settlement-parity IV and the raw exchange staging.

Family ``gfex-extra`` of the CN daily close:

* ``screener-gfex-sina-history``: rolling Sina daily bars for the eligible LC/SI grid
  (positive official volume, 1..75 days to the dated expiry), with dated GFEX terms.
* ``gfex-sina-current-terms``: same-session expiry evidence for those Sina bars.
* ``screener-gfex-sina-posted``: later Sina editions bound to the official report, and the
  registered ``cn_retained_sina_black76_atm_v1`` IV once a product's grid is complete.
* ``gfex-<product>-selected-traded-pair``: the same IV when the only missing legs cannot
  form a traded pair and cannot change the most-active month (see ``selected_pair``).
* ``gfex-official-series-iv`` and the series receipts in ``mainland-official-alternatives``:
  the exchange-reported per-month IV ``gfex_exchange_reported_series_iv_v1``.
* ``gfex-dictionary-sections``: dated terms for a product whose own dictionary request did
  not complete, read from the fully delimited section of the whole-dictionary prefix.
* ``gfex-following-session-settlements`` and ``gfex-previous-dated-terms``: the previous
  session's settlements and intact bars, confirmed by this session's complete report.

Every ``derive_*`` reads retained receipts under ``root`` (read-only) and returns a
:class:`stage.Lane` whose folder is ``out_root/<lane>`` (default ``root``). Evidence files a
lane writes are hashed into content-derived receipt IDs; ``publish_root`` names the session
folder those files will be published from when it differs from ``out_root``.
Every ``acquire_*`` takes an injectable HTTP client, writes ``request.json`` (or the receipt)
before the call, never reissues a claimed key, and keeps the raw bytes and checksum on failure.
"""
import codecs
import json
import math
import re
from collections import Counter, defaultdict
from datetime import UTC, date, datetime
from decimal import Decimal
from email.parser import Parser
from email.utils import parsedate_to_datetime
from hashlib import sha256
from pathlib import Path

import requests

from data_providers import lake, provenance
from data_providers.compute.bs import bs_price
from data_providers.jobs.history.cn_iv.solve import CN_RATE, solve_month
from data_providers.jobs.history.maintain_cn_option_history import option_rows

from . import exchanges
from .run import SHANGHAI, locked, now, read, save
from .stage import Lane

IV = "cn_retained_sina_black76_atm_v1"
METHOD = "black76_parity_atm_traded_pair_most_active_75d_month_all_retained_strikes_v1"
BARS = "sina_all_strikes"
SERIES = "gfex_exchange_reported_series_iv_v1"
TERMS_TAG = "gfex_native_option_contract_info"
OFFICIAL = "gfex_official_daily"
PARTIAL = "gfex_official_daily_partial_report"
PARTIAL_DICTIONARY = "gfex_partial_current_contract_dictionary_v1"
SINA_DAYLINE = ("https://stock.finance.sina.com.cn/futures/api/jsonp.php/var%20_option_daily="
                "/FutureOptionAllService.getOptionDayline")
SERIES_URL = "http://www.gfex.com.cn/u/interfacesWebTiDayQuotes/loadListOptVolatility"
TERMS_URL = "http://www.gfex.com.cn/u/interfacesWebTtQueryContractInfo/loadList"
TERMS_REFERER = "http://www.gfex.com.cn/gfex/hyxx/ywtt.shtml"
SINA_PRODUCTS = ("LC", "SI")
SERIES_PRODUCTS = frozenset({"LC", "LI", "PD", "PS", "PT", "SI"})
WINDOW = 75
PATTERN = re.compile(r"([a-z]+)(\d{4})-([CP])-(\d+(?:\.\d+)?)")
NATIVE_FIELDS = ("open", "high", "low", "close", "clearPrice", "volumn", "openInterest", "lastClear")

HISTORY = "screener-gfex-sina-history"
CURRENT_TERMS = "gfex-sina-current-terms"
POSTED = "screener-gfex-sina-posted"
VERSIONS = "sina-posted-option-versions"
SERIES_LANE = "gfex-official-series-iv"
PROBES = "mainland-official-alternatives"
SECTIONS = "gfex-dictionary-sections"
FOLLOWING = "gfex-following-session-settlements"
PREVIOUS_TERMS = "gfex-previous-dated-terms"
SINA_CLAIMS = Path("var/locks/sina-option-refresh-claims")
SINA_LOCK = Path("var/locks/sina-option-refresh-acquisition.lock")
SERIES_CLAIMS = Path("var/locks/gfex-series-volatility-claims")
GFEX_LOCK = Path("var/maintenance/gfex-daily-acquisition.lock")
MAX_BYTES = 13_000_000


# --------------------------------------------------------------------------- shared helpers

class OutputLane(Lane):
    """A Lane whose evidence files may be written away from the folder they are published from."""

    def __init__(self, root, name, release, publish_root=None):
        super().__init__(root, name, release)
        self.published = Path(publish_root) / name if publish_root else self.folder
        self.status = None

    def count(self, store, table):
        return len(self.rows.get((store, table), ()))

    def shown(self, path):
        path = Path(path)
        return self.published / path.relative_to(self.folder) if path.is_relative_to(self.folder) else path

    def evidence(self, name, obj):
        self.folder.mkdir(parents=True, exist_ok=True)
        save(self.folder / name, obj)
        return self.folder / name

    def receipt(self, store, *, receipt_path, raw_path=None, **kwargs):
        record = provenance.receipt_envelope(receipt_path=receipt_path, raw_path=raw_path, **kwargs)
        record["original_receipt_path"] = str(self.shown(receipt_path))
        if raw_path:
            record["raw_path"] = str(self.shown(raw_path))
        self.add(store, "source_receipts", record.values())
        return record


def _session(value):
    return date.fromisoformat(str(value))


def _home(root, home):
    return Path(home) if home else Path(root).parents[2]


def _artifact(stage_json, table):
    """The checksum-verified artifact dict of ``table`` in a stage manifest, or None."""
    part = read(stage_json)["artifacts"].get(table)
    if part:
        assert lake.digest(Path(part["path"])) == part["sha256"], (stage_json, table)
    return part


def _stage(folder):
    return Path(folder) / "normalized" / "stage.json"


def read_report(folder, day):
    """Decode a retained GFEX option report record by record.

    Returns ``(sections, closed, material, result)``: contracts by product, the products whose
    section ends in its own arithmetic subtotal, the receipt locations and the result note.
    A transport-incomplete body yields only its intact leading records.
    """
    folder = Path(folder)
    note = folder / "result.json"
    rec = read(note)
    raw = Path(rec["raw_path"])
    stamp = str(day).replace("-", "")
    assert rec["http_status"] == 200 and rec["parameters"] == {"trade_date": stamp, "trade_type": "1"}
    assert lake.digest(raw) == rec["raw_sha256"] and rec["raw_bytes"] == raw.stat().st_size
    text = codecs.getincrementaldecoder("utf-8")().decode(raw.read_bytes(), final=False)
    header, mark, body = text.partition(',"data":[')
    assert mark
    head = json.loads(header + "}")
    assert head["code"] == "0" and head["param"] == {k: [v] for k, v in rec["parameters"].items()}
    decoder, i, sections, closed = json.JSONDecoder(), 0, defaultdict(dict), {}
    while i < len(body):
        try:
            v, end = decoder.raw_decode(body, i)
        except ValueError:
            break
        if body[end:end + 1] not in (",", "]"):
            break
        i = end + 1
        product, code = v["varietyOrder"], v["delivMonth"]
        if code:
            match = PATTERN.fullmatch(code)
            assert match and match[1] == product and product not in closed and code not in sections[product]
            sections[product][code] = v
        elif product:
            assert product not in closed and v["variety"].endswith("小计") and sections[product]
            assert all(sum(r[k] for r in sections[product].values()) == v[k]
                       for k in ("volumn", "openInterest", "matchQtySum"))
            closed[product] = dict(contracts=len(sections[product]), volume=v["volumn"],
                                   open_interest=v["openInterest"], matched_quantity=v["matchQtySum"])
    if rec["state"] == "downloaded_validated":
        assert len(json.loads(raw.read_bytes())["data"]) == rec["native_records"] and set(sections) == set(closed)
    material = dict(receipt_path=note, raw_path=raw, endpoint=rec["endpoint"], received_at=rec["received_at"])
    return sections, closed, material, rec


def dictionary_prefix(directory, day, scope):
    """Decode the intact records of a retained (possibly truncated) GFEX contract dictionary.

    Returns ``(rows, sections, note, raw, result)``. ``sections`` lists products in body order;
    every product but the last is fully delimited by the start of the next one.
    """
    directory = Path(directory)
    note = directory / "result.json"
    result = read(note)
    raw = Path(result["raw_path"])
    assert result["state"] in ("uncertain_preserved", "transport_incomplete", "downloaded_validated")
    assert result["http_status"] == 200 and result["raw_sha256"] == lake.digest(raw)
    assert result["raw_bytes"] == raw.stat().st_size
    assert result["parameters"] == {"variety": scope, "trade_type": "1"}
    clock = datetime.fromisoformat(result["received_at"]).astimezone(SHANGHAI).date()
    assert clock >= day  # fetched after the close; contracts are checked against the dated report
    if (directory / "headers").exists():
        text = (directory / "headers").read_text().splitlines()
        headers = Parser().parsestr("\n".join(text[1:]))
        assert parsedate_to_datetime(headers["Date"]).astimezone(SHANGHAI).date() >= day
    text = codecs.getincrementaldecoder("utf-8")().decode(raw.read_bytes(), final=False)
    head, sep, body = text.partition(',"data":[')
    assert sep and json.loads(head + "}")["param"] == {"variety": [scope], "trade_type": ["1"]}
    pos, decoder, rows, sections = 0, json.JSONDecoder(), {}, []
    while pos < len(body):
        try:
            v, end = decoder.raw_decode(body, pos)
        except ValueError:
            break
        if body[end:end + 1] not in (",", "]"):
            break
        key, product = v["contractId"], v["varietyOrder"]
        assert key not in rows and key.startswith(product) and v["tradeType"].strip() == "1"
        assert v["unit"] > 0 and v["tick"] > 0 and v["startTradeDate"] <= v["endTradeDate"]
        rows[key] = v
        pos = end + 1
        if not sections or sections[-1] != product:
            assert product not in sections
            sections.append(product)
    assert rows
    return rows, sections, note, raw, result


def native_bars(raw):
    """Rows of a retained Sina ``getOptionDayline`` JSONP body."""
    text = Path(raw).read_bytes().decode("utf-8")
    prefix, payload = text.split("var _option_daily=(", 1)
    assert all(not line.strip() or line.lstrip().startswith("/*") for line in prefix.splitlines())
    assert ");" in payload
    result = json.loads(payload.split(");", 1)[0])
    assert result is None or isinstance(result, list)
    return result or []


def _val(x):
    return None if x is None or str(x).strip() in ("", "-", "--") else Decimal(str(x).strip().replace(",", ""))


def normalize_bar(native):
    """(open, high, low, close, settle, volume, oi, previous settle) of one native GFEX record."""
    a, b, c, close, settle, volume, oi, prior = (_val(native[k]) for k in NATIVE_FIELDS)
    assert volume is not None and oi is not None and min(volume, oi) >= 0
    assert volume == int(volume) and oi == int(oi)
    if a == b == c == 0:
        a = b = c = None
    return a, b, c, close, settle, volume, oi, prior


def add_option(lane, bar, rid, expiry_proof, native_settle):
    """Stage one option bar, its expiry evidence and its positive settlement."""
    tag, code, under, expiry, k, side, d, o, h, l, c, vol, _vwap, venue, p, oi, settle, _iv, delta = bar
    assert side in ("C", "P") and k > 0
    assert all(x is None or math.isfinite(x) and x >= 0 for x in (o, h, l, c, vol, oi, settle))
    assert h is None or l is None or h >= l
    assert delta is None or abs(delta) <= 1
    lane.add("cn", "option_bars", bar)
    if expiry_proof:
        assert expiry and expiry >= d
        es, rd, er, cd, cr, method = expiry_proof
        lane.add("cn", "option_bar_expiry_evidence", (tag, code, d, venue, p, k, side, expiry, es, rd, er, cd, cr, method))
        if settle is not None and settle > 0:
            lane.add("cn", "option_session_settlements",
                     (tag, venue, p, code, under, d, k, side, expiry, settle, native_settle, rid, er, None))


def best_months(by_month, day):
    """The registered Black-76 parity ATM IV of each product's most active month.

    ``by_month`` maps ``(product, expiry)`` to ``{symbol: (strike, side, close, volume)}`` of
    positive retained bars. A month qualifies only with a pair whose legs both traded; the
    month with the largest traded volume over all its retained strikes wins.
    """
    output = {}
    for (product, expiry), rows in sorted(by_month.items()):
        strikes = defaultdict(dict)
        for symbol, (strike, side, _, _) in rows.items():
            strikes[strike][side] = symbol
        both = [(strike, s["C"], s["P"]) for strike, s in sorted(strikes.items()) if set(s) == {"C", "P"}]
        model = solve_month("GFEX", both, {(day, symbol): (v[2], v[3]) for symbol, v in rows.items()}, expiry, {})
        if day not in model:
            continue
        iv, activity = model[day]
        strike, call, put_leg = min(both, key=lambda entry: abs(rows[entry[1]][2] - rows[entry[2]][2]))
        t = (expiry - day).days / 365
        call_value, put_value = rows[call][2], rows[put_leg][2]
        spot = strike * math.exp(-CN_RATE * t) + call_value - put_value
        diff = max(abs(bs_price(spot, strike, t, CN_RATE, iv, is_call) - actual)
                   for is_call, actual in ((True, call_value), (False, put_value)))
        assert diff < .02 and 0 < iv <= 5
        item = dict(product=product, expiry=str(expiry), iv=iv, activity=activity,
                    strike=strike, pair=[call, put_leg], independent_repricing_error=diff)
        if product not in output or activity > output[product]["activity"]:
            output[product] = item
    return output


def selected_pair(answer, eligible, available, by_month):
    """Decide whether a product's IV is independent of its missing legs; return the reasons or None.

    ``eligible`` maps every official leg of the product (positive or zero volume) to
    ``(expiry, strike, side, official volume)``; ``available`` is the set of eligible traded
    legs with a verified positive retained bar; ``by_month`` holds the official traded volume
    by expiry. The registered method pairs only legs that both traded, so a missing leg whose
    opposite leg has zero official volume cannot enter any pair. Its volume can only add to its
    month's activity, so the selection stands when the selected month's retained activity
    already exceeds every other month's official total.
    """
    expiry = date.fromisoformat(answer["expiry"])
    missing = sorted(s for s, (_, _, _, v) in eligible.items() if v > 0 and s not in available)
    if not missing:
        return None
    index = {(e, k, side): s for s, (e, k, side, _) in eligible.items()}
    opposites = {}
    for s in missing:
        e, k, side, _ = eligible[s]
        other = index.get((e, k, "P" if side == "C" else "C"))
        if other is None or eligible[other][3] != 0:
            return None
        opposites[s] = other
    lower = answer["activity"]
    gap = sum(eligible[s][3] for s in missing if eligible[s][0] == expiry)
    if lower != by_month[expiry] - gap or any(s in answer["pair"] for s in missing):
        return None
    competing = {str(e): v for e, v in sorted(by_month.items()) if e != expiry}
    if competing and not lower > max(competing.values()):
        return None
    return dict(missing=missing, opposites=opposites, activity_lower=lower,
                activity_upper=by_month[expiry], competing_upper=competing)


def dated_terms(root, session, products):
    """Session GFEX terms of ``products`` from the exchange stage, keyed by dashless code.

    The contract dictionary is a current snapshot, dated by its Shanghai fetch day. It is
    acquired after the session's close, so its report day is the session or a later day
    before the following session's open. Listed contract terms do not change, so the
    snapshot's contracts whose listing window spans the session are the session's
    contracts; callers check them against the dated option report.
    """
    part = _artifact(_stage(Path(root) / "gfex"), "cn.option_contract_snapshots")
    unders = [f"CN:GFEX:{p}" for p in products]
    with lake.configured_connection() as db:
        [(day,)] = db.execute("SELECT DISTINCT report_date FROM read_parquet(?) WHERE venue='GFEX' AND underlying=ANY(?)",
                              [part["path"], unders]).fetchall()
        assert day >= session, (day, session)
        rows = db.execute("SELECT contract_code,underlying,expiry,strike,call_put,source_receipt FROM read_parquet(?) "
                          "WHERE venue='GFEX' AND report_date=? AND underlying=ANY(?) "
                          "AND strptime(json_extract_string(native_fields,'$.startTradeDate'),'%Y%m%d')::DATE<=? AND expiry>=?",
                          [part["path"], day, unders, session, session]).fetchall()
    terms = {c.replace("-", ""): (c, u, e, k, cp, rid) for c, u, e, k, cp, rid in rows}
    assert len(terms) == len(rows)
    return terms, part


def eligible_grid(session, root, products=SINA_PRODUCTS):
    """The registered method's eligible legs: positive official volume, 1..75 days to the dated expiry."""
    session = _session(session)
    day_root = Path(root) / "gfex" / str(session)
    note, raw, info = exchanges.retained(day_root / "gfex-options")
    lower = {p.lower() for p in products}
    live = {v["delivMonth"].replace("-", ""): v for v in read(raw)["data"]
            if v["varietyOrder"] in lower and v["delivMonth"]}
    terms, part = dated_terms(root, session, products)
    assert terms.keys() == live.keys()
    _, fraw, _ = exchanges.retained(day_root / "gfex-futures")
    actual = {v["varietyOrder"] + v["delivMonth"] for v in read(fraw)["data"] if v["delivMonth"]}
    grid = {}
    for sym, v in live.items():
        code, _under, expiry, _strike, side, rid = terms[sym]
        if v["volumn"] > 0 and 1 <= (expiry - session).days <= WINDOW:
            product, month, cp, k = PATTERN.fullmatch(code).groups()
            assert product + month in actual and cp == side
            grid[sym] = dict(symbol=sym, native_symbol=code, product=product.upper(), expiry=expiry, strike=float(k),
                             side=side, underlying=product + month, volume=int(v["volumn"]), terms=rid)
    return grid, live, terms, part, (note, raw, info)


def sina_url(symbol):
    return requests.Request("GET", SINA_DAYLINE, params={"symbol": symbol}).prepare().url


def _sina_key(*parts):
    return sha256(json.dumps(list(parts)).encode()).hexdigest()


# --------------------------------------------------------------------------- acquisition

def _capture_sina(client, item, folder, claim, session):
    """Retain one Sina daily-bar response; the receipt and claim exist before the call."""
    folder.mkdir(parents=True)
    path = folder / "receipt.json"
    record = dict(item, target_session=str(session), started_utc=now(), status="in_flight")
    save(path, record)
    claim.parent.mkdir(parents=True, exist_ok=True)
    with claim.open("x") as handle:
        json.dump({"receipt_path": str(path)}, handle)
    try:
        reply = client.get(item["url"], timeout=(8, 25), allow_redirects=False,
                           headers={"User-Agent": "Mozilla/5.0", "Referer": "https://stock.finance.sina.com.cn/"})
        record["http_status"] = reply.status_code
        raw = folder / "response.dat"
        with raw.open("xb") as stream:
            stream.write(reply.content)
        record.update(raw_path=str(raw), raw_sha256=lake.digest(raw), status="http_failure")
        if reply.status_code == 200:
            bars = native_bars(raw)
            record.update(status="retained", rows=len(bars), latest=max((r["d"] for r in bars), default=None))
    except (requests.RequestException, AssertionError, UnicodeError, KeyError, ValueError) as exc:
        record.update(status="failed", error_type=type(exc).__name__)
    finally:
        record["finished_utc"] = now()
        save(path, record)
    return record


def _client(client):
    if client is not None:
        return client, None
    session = requests.Session()
    session.trust_env = False
    return session, session


def acquire_sina_history(home, root, session, release, *, client=None):
    """Request each eligible LC/SI contract's rolling Sina daily bars once for ``session``.

    Publication: Sina's daily line includes the session after the close; a contract with no
    positive bar for the session is re-requested only through ``acquire_posted_versions``.
    Claims: ``var/locks/sina-option-refresh-claims/<sha256([url, session])>.json``.
    """
    session, home, root = _session(session), Path(home), Path(root)
    out = root / HISTORY
    grid, *_ = eligible_grid(session, root)
    claims = home / SINA_CLAIMS
    client, owned = _client(client)
    try:
        with locked(home / SINA_LOCK):
            out.mkdir(parents=True, exist_ok=True)
            reused, new = {}, []
            for sym, spec in sorted(grid.items()):
                url = sina_url(sym)
                item = dict(symbol=sym, native_symbol=spec["native_symbol"], product=spec["product"],
                            expiry=str(spec["expiry"]), strike=spec["strike"], side=spec["side"],
                            underlying=spec["underlying"], endpoint=SINA_DAYLINE, url=url,
                            key=_sina_key(url, str(session)))
                claim = claims / (item["key"] + ".json")
                if claim.is_file():
                    reused[sym] = read(claim)["receipt_path"]
                else:
                    new.append(item)
            if not (out / "plan.json").is_file():
                save(out / "plan.json", dict(target=str(session), source_release=release, reused=reused, new=new,
                                             utc=now()))
            outcomes = {}
            for item in new:
                folder, claim = out / item["symbol"], claims / (item["key"] + ".json")
                if folder.exists() or claim.exists():
                    outcomes[item["symbol"]] = "protected"
                    continue
                record = _capture_sina(client, item, folder, claim, session)
                outcomes[item["symbol"]] = record["status"]
                if record.get("http_status") in (403, 429):
                    break
            return dict(session=str(session), planned=len(grid), reused=len(reused), outcomes=outcomes)
    finally:
        if owned:
            owned.close()


def acquire_posted_versions(home, root, session, release, *, client=None):
    """Request a later Sina edition for each eligible leg whose first response lacked the session.

    Bound to affirmative evidence: the dated official report shows positive volume for the leg.
    Claim: ``sha256([url, session, official raw sha256, earlier raw sha256])``. Writes
    ``sina-posted-option-versions/status.json`` with the GFEX cases.
    """
    session, home, root = _session(session), Path(home), Path(root)
    lane = root / VERSIONS
    options = lane / "options"
    if (lane / "status.json").is_file():
        return read(lane / "status.json")
    history = read(root / HISTORY / "status.json")
    specs = {x["symbol"]: x for x in read(root / HISTORY / "plan.json")["new"]}
    gstatus = {s: (value, x["source"]) for x in history["checked_grids"] for s, value in x["unavailable"].items()}
    claims = home / SINA_CLAIMS
    client, owned = _client(client)
    outcomes = {}
    try:
        with locked(home / SINA_LOCK):
            options.mkdir(parents=True, exist_ok=True)
            for sym in sorted(gstatus):
                it = specs[sym]
                original = Path(read(claims / (it["key"] + ".json"))["receipt_path"])
                r = read(original)
                rec = dict(original=str(original), original_state=r["status"], original_sha256=lake.digest(original))
                outcomes[sym] = rec
                if r["status"] != "retained":
                    rec.update(state="protected_original_" + r["status"])
                    continue
                raw = Path(r["raw_path"])
                assert lake.digest(raw) == r["raw_sha256"]
                seen = [x for x in native_bars(raw) if x["d"] == str(session)]
                if seen and float(seen[0]["v"]) > 0:
                    rec.update(state="already_positive")
                    continue
                state, proof = gstatus[sym]
                assert state == "no_positive_sina_bar_on_session"
                key = _sina_key(it["url"], str(session), proof["raw_sha256"], r["raw_sha256"])
                secondary = claims / (key + ".json")
                request = dict(it, key=key, first_claim=str(claims / (it["key"] + ".json")),
                               earlier_raw_sha256=r["raw_sha256"], new_publication_evidence=proof["receipt"],
                               signal_sha256=proof["raw_sha256"])
                n = options / sym / "receipt.json"
                if secondary.exists():
                    n = Path(read(secondary)["receipt_path"])
                    result = read(n) if n.is_file() else {}
                elif not (options / sym).exists():
                    result = _capture_sina(client, request, options / sym, secondary, session)
                else:
                    result = {}
                rec.update(state=result.get("status", "protected_pending_request"), later_original=str(n),
                           signal=proof["receipt"])
                if result.get("status") == "retained":
                    rr = Path(result["raw_path"])
                    assert lake.digest(rr) == result["raw_sha256"] and result["earlier_raw_sha256"] == r["raw_sha256"]
                    positive = [x for x in native_bars(rr) if x["d"] == str(session) and float(x["v"]) > 0
                                and float(x["c"]) > 0]
                    assert len(positive) <= 1
                    rec.update(state="positive_posted_native_bar" if positive else "later_daily_file_has_no_positive_bar",
                               raw_sha256=result["raw_sha256"], latest=result["latest"],
                               native_row=positive[0] if positive else None)
                if result.get("http_status") in (403, 429):
                    break
    finally:
        if owned:
            owned.close()
    status = dict(day=str(session), cases=outcomes, counts=Counter(r["state"] for r in outcomes.values()), utc=now())
    save(lane / "status.json", status)
    return status


def _post_once(client, folder, url, fields, *, claim=None, referer=TERMS_REFERER, validate=None):
    """POST one form once: request.json (and claim) first, raw bytes and result.json always."""
    folder = Path(folder)
    if (folder / "result.json").is_file():
        return read(folder / "result.json")
    if folder.exists() or (claim and claim.exists()):
        return dict(state="previously_claimed")
    folder.mkdir(parents=True)
    request = dict(method="POST", endpoint=url, parameters=fields, requested=now(), retries=0,
                   request_path=str(folder / "request.json"), body_format="form")
    if claim:
        claim.parent.mkdir(parents=True, exist_ok=True)
        with claim.open("x") as handle:
            json.dump(request, handle)
    save(folder / "request.json", request)
    info = dict(request, state="transport_incomplete")
    raw = folder / "response.dat"
    try:
        with client.post(url, data=fields, headers={"User-Agent": "Mozilla/5.0", "Referer": referer},
                         timeout=(8, 40), allow_redirects=False, stream=True) as response:
            info["http_status"] = response.status_code
            info["source_date_header"] = response.headers.get("Date")
            with raw.open("xb") as stream:
                for block in response.iter_content(16384):
                    stream.write(block)
                    if stream.tell() > MAX_BYTES:
                        raise ValueError("report exceeds size bound")
            info["state"] = "retained_original" if response.status_code == 200 else "protected_HTTP_response"
        if info["state"] == "retained_original" and validate:
            info.update(validate(raw))
    except (requests.RequestException, ValueError, OSError, AssertionError, KeyError) as err:
        info["error_type"] = type(err).__name__
    if raw.exists():
        info.update(raw_path=str(raw), raw_bytes=raw.stat().st_size, raw_sha256=lake.digest(raw))
    info["received_at"] = now()
    save(folder / "result.json", info)
    return info


def series_days(home, session, release):
    """CN sessions after the last exchange-reported series IV certified in ``release``, through ``session``."""
    session = _session(session)
    with lake.connect_store(home, "history", backend="parquet", release=release) as db:
        last, = db.execute("SELECT max(day) FROM iv_observations_v2 WHERE datasource_tag=? AND method_id=?",
                           [SERIES, SERIES]).fetchone()
    with lake.connect_store(home, "reference", backend="parquet", release=release) as db:
        days = [d for d, in db.execute("SELECT day FROM calendar WHERE venue='CN' AND is_open AND day>? AND day<=? "
                                       "ORDER BY day", [last, session]).fetchall()]
    assert days and days[-1] == session
    return last, days


def acquire_series_volatility(home, root, session, release, *, days=None, client=None):
    """Request GFEX ``loadListOptVolatility`` once per uncertified session, newest first.

    Folder: ``mainland-official-alternatives/gfex-series-volatility-<day>``; claim:
    ``var/locks/gfex-series-volatility-claims/<sha256([POST, url, fields])>.json``.
    An empty official list is retained and reported as ``official_report_empty``.
    """
    session, home, root = _session(session), Path(home), Path(root)
    if days is None:
        _, days = series_days(home, session, release)
    client, owned = _client(client)
    states = {}
    try:
        with locked(home / GFEX_LOCK):
            for ds in sorted(days, reverse=True):
                fields = {"trade_date": f"{ds:%Y%m%d}"}
                key = sha256(json.dumps(["POST", SERIES_URL, fields], sort_keys=True).encode()).hexdigest()
                r = _post_once(client, root / PROBES / f"gfex-series-volatility-{ds}", SERIES_URL, fields,
                               claim=home / SERIES_CLAIMS / (key + ".json"),
                               referer=exchanges.GFEX_REFERER)
                states[str(ds)] = r["state"]
                if r.get("http_status") in (403, 429) or r["state"] == "transport_incomplete":
                    break
    finally:
        if owned:
            owned.close()
    return states


def acquire_product_terms(home, root, session, products, *, client=None):
    """Request the dated GFEX option contract dictionary once per product (native variety filter).

    Folder ``gfex-product-terms/<product>``. The dictionary is a current snapshot: request it
    after the session's close and before the next session opens; its native clock must fall on
    ``session``. A body cut in transport is retained as ``transport_incomplete`` for
    ``derive_dictionary_sections``.
    """
    session, home, root = _session(session), Path(home), Path(root)
    client, owned = _client(client)
    outcomes = {}

    def validator(product):
        def check(raw):
            obj = read(raw)
            assert str(obj["code"]) == "0" and obj["param"] == {"variety": [product], "trade_type": ["1"]}
            report_day = datetime.fromtimestamp(obj["time"] / 1000, SHANGHAI).date()
            assert report_day == session
            data = obj["data"]
            if not (data and all(r["varietyOrder"] == product and r["tradeType"].strip() == "1" for r in data)):
                return dict(state="empty_or_unscoped_response", rows=len(data))
            assert len({r["contractId"] for r in data}) == len(data)
            assert all(r["startTradeDate"] <= r["endTradeDate"] and r["unit"] > 0 and r["tick"] > 0 for r in data)
            return dict(state="downloaded_validated", report_day=str(report_day), rows=len(data))
        return check

    try:
        with locked(home / GFEX_LOCK):
            for product in products:
                r = _post_once(client, root / "gfex-product-terms" / product, TERMS_URL,
                               {"variety": product, "trade_type": "1"}, validate=validator(product))
                outcomes[product] = r["state"]
                if r["state"] != "downloaded_validated" and not (r["state"] == "transport_incomplete"
                                                                 and r.get("http_status") == 200):
                    break
    finally:
        if owned:
            owned.close()
    return outcomes


def acquire_whole_terms(home, root, session, *, client=None):
    """Request the whole dated GFEX option contract dictionary once (folder ``gfex-terms``).

    A body cut in transport keeps its intact leading product sections for
    ``derive_dictionary_sections``; the response is never re-requested for the session.
    """
    session, home, root = _session(session), Path(home), Path(root)
    client, owned = _client(client)

    def check(raw):
        obj = read(raw)
        assert str(obj["code"]) == "0" and obj["param"] == {"variety": [""], "trade_type": ["1"]}
        report_day = datetime.fromtimestamp(obj["time"] / 1000, SHANGHAI).date()
        assert report_day == session and len(obj["data"]) > 100
        assert all(i["startTradeDate"] <= i["endTradeDate"] for i in obj["data"])
        return dict(state="downloaded_validated", report_day=str(report_day), rows=len(obj["data"]))

    try:
        with locked(home / GFEX_LOCK):
            return _post_once(client, root / "gfex-terms", TERMS_URL, {"variety": "", "trade_type": "1"}, validate=check)
    finally:
        if owned:
            owned.close()


# --------------------------------------------------------------------------- Sina lanes

def derive_sina_history(session, root, release, *, out_root=None, publish_root=None, clock=None):
    """``screener-gfex-sina-history``: positive Sina bars of the eligible grid with dated expiries."""
    session, root = _session(session), Path(root)
    lane = OutputLane(out_root or root, HISTORY, release, publish_root)
    src = root / HISTORY
    plan_file = src / "plan.json"
    plan = read(plan_file)
    grid, _live, _terms, _, (note, _raw_report, info) = eligible_grid(session, root)
    _sections, closed, _, _ = read_report(root / "gfex" / str(session) / "gfex-options", session)
    assert {p.lower() for p in SINA_PRODUCTS} <= set(closed)
    receipts = {v["symbol"]: src / v["symbol"] / "receipt.json" for v in plan["new"]}
    receipts.update({s: Path(p) for s, p in plan["reused"].items()})
    assert set(receipts) == set(grid), "acquisition plan does not match the dated grid"
    _, fraw, finfo = exchanges.retained(root / "gfex" / str(session) / "gfex-futures")
    ref = dict(receipt=str(note), sha256=lake.digest(note), raw_sha256=info["raw_sha256"],
               future_receipt=str(fraw.with_name("result.json")), future_raw_sha256=finfo["raw_sha256"],
               closed=sorted(closed))
    held, bars_by, evidence = {}, defaultdict(dict), {}
    for sym in sorted(grid):
        it, path = grid[sym], receipts[sym]
        if not path.is_file():
            held[sym] = "not_issued_after_provider_hold"
            continue
        rec = read(path)
        assert rec["url"] == sina_url(sym) and rec["symbol"] == sym
        if rec["status"] != "retained":
            held[sym] = rec["status"]
            continue
        raw = Path(rec["raw_path"])
        assert rec["http_status"] == 200 and lake.digest(raw) == rec["raw_sha256"]
        data = [r for r in native_bars(raw) if r["d"] == str(session) and float(r["v"]) > 0]
        assert len(data) <= 1
        evidence[sym] = dict(receipt=str(path), receipt_sha256=lake.digest(path), raw_sha256=rec["raw_sha256"])
        if not data:
            continue
        [row] = option_rows(data, "GFEX", it["product"], sym, it["expiry"], session)
        assert row[4:7] == (it["strike"], it["side"], session)
        o, h, lo, c, volume = row[7:12]
        assert c > 0 and volume > 0
        if o == h == lo == 0:
            row = (*row[:7], None, None, None, *row[10:])
        else:
            assert lo <= min(o, c) <= max(o, c) <= h
        lane.add("cn", "option_bars", (*row[:2], it["underlying"], *row[3:]))
        bars_by[it["product"]][sym] = (it["strike"], it["side"], c, volume)
        digest = lake.digest(path)
        scope = lane.evidence(sym + "-scope.json", dict(
            symbol=sym, underlying=it["underlying"], expiry=rec["expiry"], dates=[str(session)],
            native_receipt=str(path), native_receipt_sha256=digest, raw_sha256=rec["raw_sha256"],
            original_target=rec["target_session"]))
        lane.receipt("cn", datasource_tag=BARS, provider="Sina", receipt_path=scope, raw_path=raw, endpoint=rec["url"],
                     received_at=rec["finished_utc"],
                     parameters=dict(venue="GFEX", dataset="cn_option_bars", contract_ids=[sym], dates=[str(session)],
                                     native_receipt=str(path), native_receipt_sha256=digest))
    ledger = []
    for product in SINA_PRODUCTS:
        ids = {s: it["volume"] for s, it in grid.items() if it["product"] == product}
        data = bars_by[product]
        missing = sorted(set(ids) - set(data))
        different = {s: [vol, data[s][3]] for s, vol in ids.items() if s in data and vol != data[s][3]}
        item = dict(day=str(session), product=product, total_eligible_traded=len(ids),
                    retained_matches=len(ids) - len(missing) - len(different),
                    unavailable={s: held.get(s, "no_positive_sina_bar_on_session") for s in missing},
                    different_native_volume=different, source=ref)
        if not missing and not different:
            stack = defaultdict(dict)
            for s in ids:
                stack[product, grid[s]["expiry"]][s] = data[s]
            chosen = best_months(stack, session).get(product)
            if chosen:
                item["selection"] = chosen
                bundle = lane.evidence(f"{product}-{session}-qualified.json", dict(
                    day=str(session), product=product, grid=ids, selection=chosen, native=ref,
                    retained={s: evidence[s] for s in sorted(ids)}, method=METHOD))
                _iv_rows(lane, session, product, chosen, plan_file, bundle,
                         "offline/retained-sina-gfex-option-bars/black76",
                         dict(method=METHOD, day=str(session), product=product), clock)
        ledger.append(item)
    lane.status = dict(scope=len(grid), additional_bars=lane.count("cn", "option_bars"), checked_grids=ledger,
                       holds=held, utc=now())
    return lane


def _iv_rows(lane, session, product, choice, receipt_path, bundle, endpoint, parameters, clock):
    stamp = (clock or datetime.now(UTC)).astimezone(UTC).replace(tzinfo=None)
    env = lane.receipt("history", datasource_tag=IV, provider="data_providers_derived", receipt_path=receipt_path,
                       raw_path=bundle, endpoint=endpoint, received_at=stamp, parameters=parameters)
    expiry = date.fromisoformat(choice["expiry"])
    lane.add("cn", "iv_history", (session, product, expiry, choice["iv"], None, IV))
    lane.add("history", "iv_observations_v2", (
        f"CN:GFEX:{product}", product, "CN", "GFEX", session, IV, IV, METHOD, choice["iv"], None,
        (expiry - session).days, expiry, None, None, None, env["receipt_id"], env["raw_sha256"], stamp,
        "derived_from_checksum_verified_retained_sina_inputs", "cross_source_inconsistent", "not_compared"))
    return env


def derive_sina_current_terms(session, root, release, *, history=None, out_root=None, publish_root=None):
    """``gfex-sina-current-terms``: dated-dictionary expiry evidence for each Sina history bar."""
    session, root = _session(session), Path(root)
    lane = OutputLane(out_root or root, CURRENT_TERMS, release, publish_root)
    part = _artifact(_stage(Path(history or root / HISTORY)), "cn.option_bars")
    terms, _ = dated_terms(root, session, SINA_PRODUCTS)
    if not part:
        return lane
    with lake.configured_connection() as db:
        bars = db.execute("SELECT source,contract,underlying,day,product,strike,call_put,expiry FROM read_parquet(?)",
                          [part["path"]]).fetchall()
    for src, sym, fut, dt, prod, strike, side, expiry in bars:
        code, product, end, k, cp, rid = terms[sym]
        assert src == BARS and dt == session and product == "CN:GFEX:" + prod and side == cp
        assert code.split("-")[0] == fut and Decimal(str(strike)) == Decimal(str(k)) and expiry == end
        lane.add("cn", "option_bar_expiry_evidence", (src, sym, dt, "GFEX", prod, strike, side, end, TERMS_TAG,
                                                      session, rid, None, None, "same_session"))
    lane.status = dict(session=str(session), verified_bars=len(bars), utc=now())
    return lane


def derive_sina_posted(session, root, release, *, history=None, out_root=None, publish_root=None, clock=None):
    """``screener-gfex-sina-posted``: later Sina editions checked against the dated official report.

    Each eligible leg uses its later edition when one carries a positive session bar, else its
    first response. A product's IV is staged when every eligible leg has a verified bar whose
    volume equals the official volume.
    """
    session, root = _session(session), Path(root)
    lane = OutputLane(out_root or root, POSTED, release, publish_root)
    earlier = root / HISTORY
    history = Path(history or earlier)
    versions = root / VERSIONS / "status.json"
    updates = read(versions)["cases"]
    scope = read(earlier / "plan.json")
    specs = {i["symbol"]: i for i in scope["new"]}
    assert not scope["reused"]
    grid, live, _terms, terms_part, (official, _, record) = eligible_grid(session, root)
    assert grid.keys() == specs.keys()
    old_part = _artifact(_stage(history), "cn.option_bars")
    with lake.configured_connection() as db:
        known = {r[0]: r[1:] for r in db.execute("SELECT contract,strike,call_put,expiry,close,volume FROM read_parquet(?)",
                                                 [old_part["path"]]).fetchall()} if old_part else {}
    groups, evidence, held = defaultdict(lambda: defaultdict(dict)), {}, {}
    for sym in sorted(grid):
        it, product, expiry, tid = specs[sym], grid[sym]["product"], grid[sym]["expiry"], grid[sym]["terms"]
        note = earlier / sym / "receipt.json"
        if updates.get(sym, {}).get("state") == "positive_posted_native_bar":
            note = Path(updates[sym]["later_original"])
        r = read(note)
        if r["status"] != "retained":
            held[sym] = r["status"] + "_" + str(r.get("error_type", ""))
            continue
        raw = Path(r["raw_path"])
        assert r["symbol"] == sym and r["url"] == it["url"] and lake.digest(raw) == r["raw_sha256"]
        assert r["target_session"] == str(session)
        dated = [x for x in native_bars(raw) if x["d"] == str(session) and float(x["c"]) > 0 and float(x["v"]) > 0]
        assert len(dated) <= 1
        if not dated:
            held[sym] = "no_positive_bar_in_dated_history"
            continue
        bar, = option_rows(dated, "GFEX", product, sym, expiry, session)
        _, _, _, e, k, cp, ds, o, h, lo, c, v, *rest = bar
        assert (e, k, cp, ds) == (expiry, it["strike"], it["side"], session)
        if live[sym]["volumn"] != v:
            held[sym] = "native_and_official_volume_disagree"
            continue
        groups[product][product, expiry][sym] = (k, cp, c, v)
        evidence[sym] = dict(receipt=str(note), receipt_sha256=lake.digest(note), raw_sha256=r["raw_sha256"],
                             terms=tid, expiry=str(expiry), official_volume=v)
        if sym in known:
            assert known[sym] == (k, cp, expiry, c, v)
            continue
        if (o, h, lo) == (0, 0, 0):
            o = h = lo = None
        else:
            assert lo <= min(o, c) <= max(o, c) <= h
        env = lane.receipt("cn", datasource_tag=BARS, provider="Sina", receipt_path=note, raw_path=raw,
                           endpoint=r["url"], received_at=r["finished_utc"],
                           parameters=dict(venue="GFEX", dataset="cn_option_bars", contract_ids=[sym],
                                           dates=[str(session)], official_daily_sha256=record["raw_sha256"]))
        add_option(lane, (*bar[:2], it["underlying"], e, k, cp, ds, o, h, lo, c, v, *rest), env["receipt_id"],
                   (TERMS_TAG, session, tid, None, None, "same_session"), None)
    plan = lane.evidence("plan.json", dict(
        day=str(session), provider_version_outcomes=str(versions), provider_version_outcomes_sha256=lake.digest(versions),
        official_report=str(official), official_raw_sha256=record["raw_sha256"], term_snapshot=terms_part,
        original_grid=str(earlier / "plan.json")))
    outcomes = []
    for prod in SINA_PRODUCTS:
        ids = {s for s, it in specs.items() if it["product"] == prod}
        missing = sorted(ids - evidence.keys())
        row = dict(product=prod, day=str(session), total_eligible_traded=len(ids),
                   retained_matches=len(ids) - len(missing), unavailable={s: held[s] for s in missing},
                   different_native_volume={s: held[s] for s in missing
                                            if held[s] == "native_and_official_volume_disagree"})
        if not missing:
            choice = best_months(groups[prod], session).get(prod)
            if choice:
                row["selection"] = choice
                bundle = lane.evidence(prod + "-selection.json", dict(
                    selection=choice, contracts={s: evidence[s] for s in sorted(ids)}, official=record["raw_sha256"],
                    method=METHOD, day=str(session)))
                _iv_rows(lane, session, prod, choice, plan, bundle, "offline/retained-sina-gfex-option-bars/black76",
                         dict(method=METHOD, day=str(session), product=prod), clock)
        outcomes.append(row)
    lane.status = dict(day=str(session), additional_bars=lane.count("cn", "option_bars"), checked_grids=outcomes,
                       utc=now())
    return lane


def derive_selected_traded_pair(session, root, release, product, *, posted=None, history=None, out_root=None,
                                publish_root=None, clock=None):
    """``gfex-<product>-selected-traded-pair``: the registered IV when only unpairable legs are missing.

    Applies when the posted grid of ``product`` is incomplete. Returns None unless
    :func:`selected_pair` shows that no missing leg can enter a traded pair or change the
    most-active month; then the IV equals what the complete grid would give.
    """
    session, root = _session(session), Path(root)
    posted, history = Path(posted or root / POSTED), Path(history or root / HISTORY)
    status_file = posted / "status.json"
    grid_row = next(v for v in read(status_file)["checked_grids"] if v["product"] == product)
    remaining = grid_row["unavailable"]
    if not remaining or "selection" in grid_row:
        return None
    lane = OutputLane(out_root or root, f"gfex-{product.lower()}-selected-traded-pair", release, publish_root)
    specs = {v["symbol"]: v for v in read(root / HISTORY / "plan.json")["new"] if v["product"] == product}
    rp, raw, rr = exchanges.retained(root / "gfex" / str(session) / "gfex-options")
    native = {v["delivMonth"].replace("-", ""): v for v in read(raw)["data"]
              if v["varietyOrder"] == product.lower() and v["delivMonth"]}
    terms, termfile = dated_terms(root, session, [product])
    bar_files = [_artifact(_stage(folder), "cn.option_bars") for folder in (history, posted)]
    bar_files = [p for p in bar_files if p]
    with lake.configured_connection() as db:
        bars = {s: (k, cp, c, v, ex) for s, k, cp, c, v, ex in db.execute(
            "SELECT contract,strike,call_put,close,volume,expiry FROM read_parquet(?) "
            "WHERE venue='GFEX' AND product=? AND day=? AND source=?",
            [[p["path"] for p in bar_files], product, session, BARS]).fetchall()}
    in_window = {s for s in native if 1 <= (terms[s][2] - session).days <= WINDOW}
    eligible = {s for s in in_window if native[s]["volumn"] > 0}
    assert eligible == specs.keys() and set(bars) == eligible - remaining.keys()
    versions = read(root / VERSIONS / "status.json")["cases"]
    groups, by_month, rows = defaultdict(dict), Counter(), {}
    for s in sorted(eligible):
        by_month[terms[s][2]] += native[s]["volumn"]
        if s not in bars:
            continue
        k, cp, c, v, _stored = bars[s]
        assert v == native[s]["volumn"] and c == native[s]["close"] and (k, cp) == (specs[s]["strike"], specs[s]["side"])
        n = (Path(versions[s]["later_original"]) if versions.get(s, {}).get("state") == "positive_posted_native_bar"
             else root / HISTORY / s / "receipt.json")
        r = read(n)
        source = Path(r["raw_path"])
        assert lake.digest(source) == r["raw_sha256"]
        vrow, = [x for x in native_bars(source) if x["d"] == str(session)]
        assert float(vrow["c"]) == c and float(vrow["v"]) == v
        groups[product, terms[s][2]][s] = (k, cp, c, v)
        rows[s] = dict(source=str(n), native_sha256=r["raw_sha256"], terms=terms[s][5], close=c, volume=v)
    answer = best_months(groups, session).get(product)
    legs = {s: (terms[s][2], float(PATTERN.fullmatch(terms[s][0])[4]), terms[s][4], native[s]["volumn"])
            for s in in_window}
    proof = selected_pair(answer, legs, set(bars), by_month) if answer else None
    if not proof:
        return None
    binder = lane.evidence("plan.json", dict(day=str(session), previous_control=str(status_file),
                                             previous_sha256=lake.digest(status_file), typed_inputs=bar_files,
                                             term_report=termfile, dated_venue=rr["raw_sha256"]))
    selection = lane.evidence("selection.json", dict(
        day=str(session), market="GFEX", product=product, selected=answer, registered_method=METHOD,
        native_rows=rows, eligible_rows=len(eligible), exact_daily_bars=len(bars), missing_native=remaining,
        unpaired_native=proof["missing"],
        official_options={s: dict(volume=native[s]["volumn"], source=str(rp)) for s in proof["missing"]},
        opposites={proof["opposites"][s]: dict(volume=native[proof["opposites"][s]]["volumn"], source=str(rp))
                   for s in proof["missing"]},
        activity_lower=proof["activity_lower"], activity_upper=proof["activity_upper"],
        competing_upper=proof["competing_upper"], iv_independent_of_missing_price=True))
    _iv_rows(lane, session, product, answer, binder, selection,
             "offline/retained-sina-gfex-option-history/positive-traded-pair",
             dict(method=METHOD, day=str(session), product=product, native_daily_bars=len(bars),
                  eligible_traded_legs=len(eligible)), clock)
    lane.status = dict(selection=answer, original=str(lane.shown(selection)), missing_native_bars=remaining, utc=now())
    return lane


# --------------------------------------------------------------------------- exchange-reported series IV

def _series_report(root, ds):
    """(note, raw, rows) of a retained non-empty series report for ``ds``, or None."""
    folder = Path(root) / PROBES / f"gfex-series-volatility-{ds}"
    if not (folder / "result.json").is_file():
        return None
    r = read(folder / "result.json")
    if r["state"] != "retained_original":
        return None
    raw = Path(r["raw_path"])
    assert r["endpoint"] == SERIES_URL and lake.digest(raw) == r["raw_sha256"]
    obj = json.loads(raw.read_bytes(), parse_float=Decimal)
    assert str(obj["code"]) == "0" and obj["param"] == {"trade_date": [f"{ds:%Y%m%d}"]}
    return (folder / "result.json", raw, r, obj["data"]) if obj["data"] else None


def derive_official_series_iv(session, root, release, *, days=None, home=None, out_root=None, publish_root=None,
                              clock=None):
    """``gfex-official-series-iv``: GFEX ``hisVolatility`` per contract month as a fraction.

    Covers every CN session after the last certified observation through ``session``.
    """
    session, root = _session(session), Path(root)
    if days is None:
        _, days = series_days(_home(root, home), session, release)
    lane = OutputLane(out_root or root, SERIES_LANE, release, publish_root)
    stamp = (clock or datetime.now(UTC)).astimezone(UTC).replace(tzinfo=None)
    rejected, statuses = [], {}
    for ds in sorted(days, reverse=True):
        report = _series_report(root, ds)
        if report is None:
            statuses[str(ds)] = "unavailable_or_empty"
            continue
        note, raw, r, items = report
        env = lane.receipt("history", datasource_tag=SERIES, provider="GFEX", receipt_path=note, raw_path=raw,
                           endpoint=SERIES_URL, received_at=r["received_at"],
                           parameters=dict(day=str(ds), native_value_field="hisVolatility", native_units="percent",
                                           granularity="exchange option series keyed by underlying futures contract"))
        seen = set()
        for row in items:
            contract, product = row["seriesId"].upper(), row["varietyId"].upper()
            assert product in SERIES_PRODUCTS and re.fullmatch(product + r"[0-9]{2}(0[1-9]|1[0-2])", contract)
            assert (2000 + int(contract[-4:-2]), int(contract[-2:])) >= (ds.year, ds.month) and contract not in seen
            seen.add(contract)
            value = row["hisVolatility"]
            if value is None or not 0 < Decimal(str(value)) <= 500:
                rejected.append(dict(day=str(ds), contract=contract, value=str(value), receipt_id=env["receipt_id"]))
                continue
            lane.add("history", "iv_observations_v2", (
                f"CN:GFEX:{contract}", contract, "CN", "GFEX", ds, SERIES, SERIES, SERIES,
                float(Decimal(str(value)) / 100), None, None, None, None, None, None, env["receipt_id"],
                env["raw_sha256"], stamp, "raw_checksum_verified", "cross_source_inconsistent", "not_compared"))
        statuses[str(ds)] = dict(state="reported_series", rows=len(items), raw_sha256=r["raw_sha256"])
    lane.status = dict(source=SERIES, days=statuses, rows=lane.count("history", "iv_observations_v2"),
                       rejected=rejected, utc=now())
    return lane


def probe_days(home, session, release, count=3):
    """The session and its ``count - 1`` preceding CN sessions."""
    session = _session(session)
    with lake.connect_store(home, "reference", backend="parquet", release=release) as db:
        days = [d for d, in db.execute("SELECT day FROM calendar WHERE venue='CN' AND is_open AND day<=? "
                                       "ORDER BY day DESC LIMIT ?", [session, count]).fetchall()]
    assert days[0] == session
    return sorted(days)


def derive_series_receipts(session, root, release, *, days=None, home=None, out_root=None, publish_root=None):
    """``mainland-official-alternatives``: CN-store receipts of the recent official series reports."""
    session, root = _session(session), Path(root)
    if days is None:
        days = probe_days(_home(root, home), session, release)
    lane = OutputLane(out_root or root, PROBES, release, publish_root)
    for ds in days:
        report = _series_report(root, ds)
        if report is None:
            continue
        note, raw, r, items = report
        lane.receipt("cn", datasource_tag=SERIES, provider="GFEX", receipt_path=note, raw_path=raw,
                     endpoint=r["endpoint"], received_at=r["received_at"],
                     parameters=dict(day=str(ds), source_parameters=r["parameters"],
                                     reported_series=sorted(x["seriesId"] for x in items)))
    return lane


# --------------------------------------------------------------------------- dictionary sections

def derive_dictionary_sections(session, root, release, *, exchange_stage=None, out_root=None, publish_root=None):
    """``gfex-dictionary-sections``: dated terms of products whose own dictionary did not complete.

    A product qualifies when its section in the whole-dictionary response is fully delimited
    (another product follows it), every intact record of its own partial response agrees,
    and its contracts are exactly the product's rows in the dated option report. Each other
    delimited product must agree record by record with its own validated dictionary.
    ``exchange_stage`` is the exchange stage manifest whose PS/... bars receive the terms.
    """
    session, root = _session(session), Path(root)
    product_terms = root / "gfex-product-terms"
    whole = root / "gfex-terms" / "result.json"
    if not product_terms.is_dir() or not whole.is_file() or read(whole)["state"] == "downloaded_validated":
        return None  # the whole dictionary validated: no product needs its section
    lane = OutputLane(out_root or root, SECTIONS, release, publish_root)
    rows, sections, note, raw, r = dictionary_prefix(root / "gfex-terms", session, "")
    states = {p.name: read(p / "result.json") for p in product_terms.iterdir() if (p / "result.json").is_file()}
    failed = [p for p in sections if p in states and states[p]["state"] != "downloaded_validated"]
    if not any(p in sections[:-1] for p in failed):
        return None  # no failed product has a fully delimited section to recover
    daily_note, daily_raw, info = exchanges.retained(root / "gfex" / str(session) / "gfex-options")
    report = [v for v in read(daily_raw)["data"] if v["delivMonth"]]
    complete = {}
    for prod in sections:
        if prod in failed:
            continue
        other = states[prod]
        assert other["state"] == "downloaded_validated" and other["report_day"] >= str(session)
        these = Path(other["raw_path"])
        assert lake.digest(these) == other["raw_sha256"]
        all_items = {v["contractId"]: v for v in read(these)["data"]}
        overlap = {c: v for c, v in rows.items() if v["varietyOrder"] == prod}
        assert all(all_items.get(c) == v for c, v in overlap.items())
        if prod in sections[:-1]:
            assert set(all_items) == set(overlap)
        complete[prod] = len(overlap)
    stage_json = Path(exchange_stage or _stage(root / "gfex"))
    art = read(stage_json)["artifacts"]
    part, receipts = art["cn.option_bars"], art["cn.source_receipts"]
    assert lake.digest(Path(part["path"])) == part["sha256"] and lake.digest(Path(receipts["path"])) == receipts["sha256"]
    with lake.configured_connection() as db:
        fr, = db.execute("SELECT receipt_id FROM read_parquet(?) WHERE datasource_tag=? AND raw_sha256=?",
                         [receipts["path"], OFFICIAL, info["raw_sha256"]]).fetchone()
        done = {}
        for prod in failed:
            if prod not in sections[:-1]:
                continue
            terms = {c: v for c, v in rows.items() if v["varietyOrder"] == prod}
            native = {v["delivMonth"]: v for v in report if v["varietyOrder"] == prod}
            assert set(native) == set(terms)
            own = product_terms / prod
            filtered, own_sha = {}, None
            if read(own / "result.json").get("raw_path"):
                try:
                    filtered, _, _pn, _, p = dictionary_prefix(own, session, prod)
                    own_sha = p["raw_sha256"]
                except AssertionError:
                    filtered = {}
                assert set(filtered) <= terms.keys() and all(v == terms[c] for c, v in filtered.items())
            name = "comparison.json" if len(failed) == 1 else f"comparison-{prod}.json"
            evidence = lane.evidence(name, {
                "day": str(session), "original": str(note), "original_sha256": lake.digest(note),
                "raw_sha256": r["raw_sha256"], "section_order": sections, "fully_delimited": sections[:-1],
                "daily_option_report": str(daily_note), "daily_option_report_sha256": info["raw_sha256"],
                f"{prod}_contracts": sorted(terms), f"second_{prod}_dictionary_prefix": str(own / "result.json"),
                f"second_{prod}_raw_sha256": own_sha, f"independent_{prod}_terms_matched": len(filtered),
                "other_dated_product_matches": complete})
            rid = lane.receipt("cn", datasource_tag=TERMS_TAG, provider="GFEX", receipt_path=evidence, raw_path=raw,
                               endpoint=r["endpoint"], received_at=r["received_at"],
                               parameters=dict(dataset="cn_option_contract_snapshots", day=str(session),
                                               contract_ids=sorted("GFEX:" + s for s in terms), original=str(note),
                                               whole_report="incomplete", complete_native_product=prod,
                                               qualifying_daily_raw_sha256=info["raw_sha256"],
                                               second_dictionary_raw_sha256=own_sha))["receipt_id"]
            barrows = db.execute("SELECT source,contract,underlying,strike,call_put,settle,expiry FROM read_parquet(?) "
                                 "WHERE venue='GFEX' AND product=? AND day=?",
                                 [part["path"], prod.upper(), session]).fetchall()
            assert {row[1] for row in barrows} == set(terms)
            for provider, code, und, k, cp, settle, staged in barrows:
                v = terms[code]
                match = PATTERN.fullmatch(code)
                start, expiry = map(date.fromisoformat, (v["startTradeDate"], v["endTradeDate"]))
                assert staged in (None, expiry)
                assert match and (match[1] + match[2], match[3], Decimal(match[4])) == (und, cp, Decimal(str(k)))
                assert start <= session <= expiry and Decimal(str(settle)) == Decimal(str(native[code]["clearPrice"]))
                qty = int(v["unit"])
                assert qty == v["unit"] and settle > 0
                lane.add("cn", "option_contract_snapshots", (
                    "GFEX", code, code, f"CN:GFEX:{prod.upper()}", session, expiry, expiry, None, None, cp, k, qty,
                    None, None, None, None, None, None, None, TERMS_TAG, rid, r["raw_sha256"], r["received_at"], None,
                    None, json.dumps(v, ensure_ascii=False), "source_receipt_linked"))
                lane.add("cn", "option_bar_expiry_evidence", (provider, code, session, "GFEX", prod.upper(), k, cp,
                                                              expiry, TERMS_TAG, session, rid, None, None,
                                                              "same_session"))
                lane.add("cn", "option_session_settlements", (provider, "GFEX", prod.upper(), code, und, session, k, cp,
                                                              expiry, settle, "clearPrice", fr, rid, None))
            done[prod] = len(terms)
    lane.status = dict(day=str(session), recovered_products=done, unrecovered=sorted(set(failed) - done.keys()),
                       utc=now())
    return lane


# --------------------------------------------------------------------------- previous-session settlements

def previous_session(home, session, release):
    session = _session(session)
    with lake.connect_store(home, "reference", backend="parquet", release=release) as db:
        day, = db.execute("SELECT max(day) FROM calendar WHERE venue='CN' AND is_open AND day<?", [session]).fetchone()
    return day


def _proof(material):
    note, raw = Path(material["receipt_path"]), Path(material["raw_path"])
    rec = read(note)
    assert raw.stat().st_size == rec["raw_bytes"] and lake.digest(raw) == rec["raw_sha256"]
    return dict(note=str(note), note_sha256=lake.digest(note), raw=str(raw), raw_sha256=rec["raw_sha256"])


def derive_following_session_settlements(session, root, release, previous_root, *, home=None, out_root=None,
                                         publish_root=None):
    """``gfex-following-session-settlements``: the previous session checked against this report.

    For every contract of this session's complete option report: an existing direct previous
    settlement is compared; otherwise, with dated terms covering both sessions, an intact
    record of the previous (possibly partial) report whose ``clearPrice`` equals this report's
    ``lastClear`` is staged as the previous bar, an earlier staged bar gains its settlement,
    or the reported ``lastClear`` is staged as the previous settlement.
    """
    session, root, previous_root = _session(session), Path(root), Path(previous_root)
    home = _home(root, home)
    lane = OutputLane(out_root or root, FOLLOWING, release, publish_root)
    snap = lake.Release(home, release)
    day = previous_session(home, session, release)
    info = read(root / "gfex" / str(session) / "gfex-options" / "result.json")
    if info["state"] != "downloaded_validated":
        lane.status = dict(state="requires_complete_following_report", utc=now())
        return lane
    current, closed, material, _ = read_report(root / "gfex" / str(session) / "gfex-options", session)
    current_proof = _proof(material)
    assert set(current) == set(closed)
    older, older_closed, oldmat, _ = read_report(previous_root / "gfex" / str(day) / "gfex-options", day)
    older_proof = _proof(oldmat)
    future_note, future_raw, _ = exchanges.retained(previous_root / "gfex" / str(day) / "gfex-futures")
    actual = {v["varietyOrder"] + v["delivMonth"] for v in read(future_raw)["data"] if v["delivMonth"]}
    current_stage = read(_stage(root / "gfex"))["artifacts"]
    recpart = current_stage["cn.source_receipts"]
    assert lake.digest(Path(recpart["path"])) == recpart["sha256"]
    with lake.configured_connection() as db:
        query = "SELECT contract_code,call_put,strike,expiry,report_date,source_receipt,native_fields FROM "
        rows = db.execute(query + "(" + snap.query("cn", "option_contract_snapshots") + ") WHERE venue='GFEX' "
                          "AND source=? AND report_date<=? AND expiry>=?", [TERMS_TAG, day, session]).fetchall()
        new = current_stage.get("cn.option_contract_snapshots")
        if new:
            assert lake.digest(Path(new["path"])) == new["sha256"]
            rows.extend(db.execute(query + "read_parquet(?) WHERE venue='GFEX' AND source=? AND report_date=?",
                                   [new["path"], TERMS_TAG, session]).fetchall())
        terms, revisions, ambiguous = {}, [], set()
        for code, side, strike, expiry, published, receipt, native in sorted(rows, key=lambda x: x[4]):
            item = json.loads(native)
            start = date.fromisoformat(item["startTradeDate"])
            assert date.fromisoformat(item["endTradeDate"]) == expiry and code == item["contractId"]
            match = PATTERN.fullmatch(code)
            assert match and match[1] == item["varietyOrder"] and match[3] == side
            assert Decimal(match[4]) == Decimal(str(strike))
            if code in terms and terms[code][:2] != (start, expiry):
                older_start, older_expiry, older_day, older_id = terms[code]
                agrees = (older_start <= day < session <= older_expiry) == (start <= day < session <= expiry)
                if not agrees or older_expiry != expiry:
                    ambiguous.add(code)
                revisions.append(dict(contract=code, old_start=str(older_start), new_start=str(start),
                                      old_expiry=str(older_expiry), new_expiry=str(expiry), old_report=str(older_day),
                                      new_report=str(published), old_receipt=older_id, new_receipt=receipt,
                                      agrees_on_membership=agrees))
            terms[code] = (start, expiry, published, receipt)
        for code in ambiguous:
            terms.pop(code)
        lane.evidence("dictionary-vintage-comparison.json", dict(revisions=revisions, withheld_contracts=sorted(ambiguous)))
        current_id, = db.execute("SELECT receipt_id FROM read_parquet(?) WHERE datasource_tag=? AND raw_path=? "
                                 "AND raw_sha256=?", [recpart["path"], OFFICIAL, current_proof["raw"],
                                                      current_proof["raw_sha256"]]).fetchone()
        found = db.execute("SELECT receipt_id FROM (" + snap.query("cn", "source_receipts") + ") WHERE datasource_tag=? "
                           "AND raw_path=? AND raw_sha256=?", [PARTIAL, older_proof["raw"],
                                                               older_proof["raw_sha256"]]).fetchone()
        older_id = found[0] if found else None
        old_bars = dict(db.execute("SELECT contract,settle FROM (" + snap.query("cn", "option_bars") +
                                   ") WHERE venue='GFEX' AND source=? AND day=?", [PARTIAL, day]).fetchall())
        prior_direct = dict(db.execute("SELECT contract,settlement FROM (" + snap.query("cn", "option_session_settlements")
                                       + ") WHERE venue='GFEX' AND source=? AND day=?", [PARTIAL, day]).fetchall())
        prior_expiries = {r[0] for r in db.execute("SELECT contract FROM (" + snap.query("cn", "option_bar_expiry_evidence")
                                                   + ") WHERE venue='GFEX' AND source=? AND day=?",
                                                   [PARTIAL, day]).fetchall()}
    recovered, checks = {}, Counter()
    for product, section in older.items():
        for code, row in section.items():
            if code in old_bars or code not in current.get(product, {}) or code not in terms:
                continue
            start, expiry, reported, _ = terms[code]
            if not start <= day < session <= expiry or reported != session:
                continue
            if row["clearPrice"] <= 0 or row["clearPrice"] != current[product][code]["lastClear"]:
                checks["old_intact_bar_without_following_price_match"] += 1
                continue
            match = PATTERN.fullmatch(code)
            assert match and match[1] == product and product + match[2] in actual
            recovered[code] = row
    if recovered:
        evidence = lane.evidence("two-report-comparison.json", dict(
            day=str(day), following=str(session), original=older_proof, following_original=current_proof,
            earlier_actual_futures=str(future_note), earlier_actual_futures_sha256=lake.digest(future_raw),
            contracts=sorted(recovered),
            comparison="Individually decoded complete native records with matching clearPrice and next-session lastClear."))
        comparison_id = lane.receipt("cn", datasource_tag=PARTIAL, provider="GFEX", receipt_path=evidence,
                                     raw_path=Path(older_proof["raw"]), endpoint=oldmat["endpoint"],
                                     received_at=material["received_at"],
                                     parameters=dict(dataset="cn_option_bars", day=str(day), contract_ids=sorted(recovered),
                                                     matching_next_report=str(session),
                                                     matching_next_raw_sha256=current_proof["raw_sha256"],
                                                     transport_complete=False))["receipt_id"]
    outcomes = []
    for product, section in sorted(current.items()):
        for code, row in section.items():
            match = PATTERN.fullmatch(code)
            assert match and match[1] == product
            prev = Decimal(str(row["lastClear"]))
            direct = prior_direct.get(code)
            if direct is not None:
                checks["agrees_with_existing_settlement" if prev == Decimal(str(direct))
                       else "differs_from_existing_settlement"] += 1
                if prev != Decimal(str(direct)):
                    outcomes.append(dict(contract=code, state="source_vintage_difference", prior=str(prev),
                                         existing=str(direct)))
                continue
            bound = terms.get(code)
            if not bound or not bound[0] <= day < session <= bound[1]:
                checks["no_verified_membership_on_both_sessions"] += 1
                continue
            start, expiry, reported, term_receipt = bound
            side, strike, under = match[3], Decimal(match[4]), product + match[2]
            if prev <= 0:
                checks["nonpositive_previous_settlement"] += 1
                continue
            if code in recovered:
                item = recovered[code]
                o, h, lo, c, settle, vol, oi, _ = normalize_bar(item)
                add_option(lane, (PARTIAL, code, under, expiry, strike, side, day, o, h, lo, c, vol, None, "GFEX",
                                  product.upper(), oi, settle, None, _val(item["delta"])), comparison_id,
                           (TERMS_TAG, session, term_receipt, None, None, "reported_contract_lifecycle"), "clearPrice")
                state = "earlier_complete_native_bar_confirmed_by_following_report"
            elif code in old_bars and old_bars[code] is not None and prev == Decimal(str(old_bars[code])):
                assert older_id
                if reported == session and code not in prior_expiries:
                    lane.add("cn", "option_bar_expiry_evidence", (PARTIAL, code, day, "GFEX", product.upper(), strike,
                                                                  side, expiry, TERMS_TAG, session, term_receipt, None,
                                                                  None, "reported_contract_lifecycle"))
                lane.add("cn", "option_session_settlements", (PARTIAL, "GFEX", product.upper(), code, under, day,
                                                              strike, side, expiry, prev, "clearPrice", older_id,
                                                              term_receipt, None))
                state = "earlier_direct_bar_settlement_with_verified_contract_terms"
            else:
                lane.add("cn", "option_prior_settlements", (OFFICIAL, "GFEX", product.upper(), code, day, session,
                                                            strike, side, expiry, prev, "lastClear", current_id,
                                                            term_receipt, None))
                state = "following_official_previous_settlement"
            checks[state] += 1
            outcomes.append(dict(contract=code, product=product.upper(), day=str(day), report=str(session),
                                 state=state, settlement=str(prev), listing=str(start), expiry=str(expiry),
                                 membership_receipt=term_receipt))
    ledger = lane.evidence("instrument-date-outcomes.json", outcomes)
    lane.status = dict(state="verified", previous_session=str(day), report_day=str(session),
                       earlier_report=older_proof, following_report=current_proof,
                       previous_complete_product_sections=sorted(older_closed), counts=dict(checks),
                       outcomes=str(lane.shown(ledger)), outcomes_sha256=lake.digest(ledger), utc=now())
    return lane


def derive_previous_dated_terms(session, root, release, previous_root, *, following=None, home=None, out_root=None,
                                publish_root=None):
    """``gfex-previous-dated-terms``: previous-session memberships left open by the following-session check.

    A contract withheld for lack of dated terms is admitted when the previous session's own
    dictionary holds a record identical to this session's, or when its terms come from
    ``gfex-dictionary-sections`` (dated terms the following-session check could not read).
    Admitted contracts gain the previous intact bar, settlement evidence, or the reported
    previous settlement, as in :func:`derive_following_session_settlements`.
    """
    session, root, previous_root = _session(session), Path(root), Path(previous_root)
    home = _home(root, home)
    lane = OutputLane(out_root or root, PREVIOUS_TERMS, release, publish_root)
    snap = lake.Release(home, release)
    day = previous_session(home, session, release)
    initial = Path(following or root / FOLLOWING)
    frozen = read(initial / "status.json")
    assert frozen["state"] == "verified" and frozen["previous_session"] == str(day)
    with lake.configured_connection() as db:
        tags = {t for t, in db.execute("SELECT DISTINCT datasource_tag FROM (" + snap.query("cn", "source_receipts") +
                                       ") WHERE raw_sha256=?", [frozen["earlier_report"]["raw_sha256"]]).fetchall()}
    if tags == {OFFICIAL}:
        # A complete previous report: its bars, settlements and dated expiry evidence were
        # published with that session, so no membership is left open.
        return None
    assert tags == {PARTIAL}, tags
    old, sections, note, raw, result = dictionary_prefix(previous_root / "gfex-terms", day, "")
    # The sections stage exists only when a product's own dictionary failed and was recovered.
    parts = [read(_stage(root / name))["artifacts"] for name in ("gfex", SECTIONS)
             if name == "gfex" or (root / name / "normalized" / "stage.json").is_file()]
    new, receipts, supplementary = {}, {}, set()
    with lake.configured_connection() as db:
        for i, art in enumerate(parts):
            part = art["cn.option_contract_snapshots"]
            assert lake.digest(Path(part["path"])) == part["sha256"]
            # The stage holds one dictionary snapshot, dated by its fetch day (the session or later).
            (snapshot_day,) = db.execute("SELECT max(report_date) FROM read_parquet(?)", [part["path"]]).fetchone()
            assert snapshot_day >= session, (snapshot_day, session)
            for c, n, r in db.execute("SELECT contract_code,native_fields,source_receipt FROM read_parquet(?) "
                                      "WHERE report_date=?", [part["path"], snapshot_day]).fetchall():
                assert c not in new
                new[c], receipts[c] = json.loads(n), r
                if i:
                    supplementary.add(c)
        same = {s for s in old if s in new and old[s] == new[s]}
        parent_direct = {r[0]: r[1:] for r in db.execute(
            "SELECT contract,settlement,expiry FROM (" + snap.query("cn", "option_session_settlements") +
            ") WHERE venue='GFEX' AND source=? AND day=?", [PARTIAL, day]).fetchall()}
        previous_bars = {r[0]: r[1:] for r in db.execute(
            "SELECT contract,settle,expiry FROM (" + snap.query("cn", "option_bars") +
            ") WHERE venue='GFEX' AND source=? AND day=?", [PARTIAL, day]).fetchall()}
        linked_earlier = Path(frozen["earlier_report"]["raw"])
        older_rid, = db.execute("SELECT receipt_id FROM (" + snap.query("cn", "source_receipts") +
                                ") WHERE datasource_tag=? AND raw_path=? AND raw_sha256=?",
                                [PARTIAL, str(linked_earlier), frozen["earlier_report"]["raw_sha256"]]).fetchone()
        part = parts[0]["cn.source_receipts"]
        assert lake.digest(Path(part["path"])) == part["sha256"]
        later_rid, = db.execute("SELECT receipt_id FROM read_parquet(?) WHERE datasource_tag=? AND raw_sha256=?",
                                [part["path"], OFFICIAL, frozen["following_report"]["raw_sha256"]]).fetchone()
    current, closed, material, _ = read_report(root / "gfex" / str(session) / "gfex-options", session)
    earlier, _, oldmat, _ = read_report(previous_root / "gfex" / str(day) / "gfex-options", day)
    assert set(current) == set(closed) and {s for data in current.values() for s in data} == set(new)
    prior_out = {v["contract"] for v in read(Path(frozen["outcomes"]))}
    remaining = set(new) - prior_out - parent_direct.keys()
    assert len(remaining) == frozen["counts"].get("no_verified_membership_on_both_sessions", 0)
    ambiguous = set(read(initial / "dictionary-vintage-comparison.json")["withheld_contracts"])
    admitted = {s for s in remaining if s in same or s in supplementary}
    asof = lane.evidence("dated-dictionary-comparison.json", dict(
        day=str(day), venue_http_date_verified=True, earlier_dictionary=str(note), raw_sha256=result["raw_sha256"],
        complete_product_sections=sections[:-1], individual_records_with_identical_following_terms=len(same),
        matched_contracts=sorted(admitted & same),
        following_stage=[parts[0]["cn.option_contract_snapshots"], parts[1]["cn.option_contract_snapshots"]]))
    source_id = compare_id = None
    if admitted & same:
        source_id = lane.receipt("cn", datasource_tag=PARTIAL_DICTIONARY, provider="GFEX", receipt_path=asof,
                                 raw_path=raw, endpoint=result["endpoint"], received_at=result["received_at"],
                                 parameters=dict(day=str(day), source_original=str(note), whole_response="incomplete",
                                                 complete_product_sections=sections[:-1],
                                                 exact_matching_next_session_terms=sorted(admitted & same)))["receipt_id"]
    matched = {s for s in admitted if s not in previous_bars and s in earlier.get(new[s]["varietyOrder"], {})
               and earlier[new[s]["varietyOrder"]][s]["clearPrice"] == current[new[s]["varietyOrder"]][s]["lastClear"]
               and date.fromisoformat(new[s]["startTradeDate"]) <= day}
    comparison = lane.evidence("two-report-comparison.json", dict(
        first_report=frozen["earlier_report"], following_report=frozen["following_report"],
        earlier_master=str(lane.shown(asof)), contracts=sorted(matched)))
    if matched:
        compare_id = lane.receipt("cn", datasource_tag=PARTIAL, provider="GFEX", receipt_path=comparison,
                                  raw_path=linked_earlier, endpoint=oldmat["endpoint"], received_at=material["received_at"],
                                  parameters=dict(dataset="cn_option_bars", day=str(day), contract_ids=sorted(matched),
                                                  following_report_sha256=frozen["following_report"]["raw_sha256"],
                                                  membership_evidence=str(lane.shown(asof))))["receipt_id"]
    summary, ledger = Counter(), []
    for sym in sorted(remaining):
        row = new[sym]
        product = row["varietyOrder"]
        cur = current[product][sym]
        prev = Decimal(str(cur["lastClear"]))
        start, expiry = date.fromisoformat(row["startTradeDate"]), date.fromisoformat(row["endTradeDate"])
        code = PATTERN.fullmatch(sym)
        assert code and code[1] == product
        item = dict(contract=sym, product=product.upper(), day=str(day), following_session=str(session),
                    listing=str(start), expiry=str(expiry))
        ledger.append(item)
        if not start <= day < session <= expiry:
            state = "outside_verified_contract_lifecycle"
        elif sym not in admitted:
            state = "expiry_revision_date_unconfirmed" if sym in ambiguous else "no_prior_session_terms_confirmation"
        elif prev <= 0:
            state = "no_positive_official_previous_settlement"
        else:
            same_day = sym in same
            ref = source_id if same_day else receipts[sym]
            source = PARTIAL_DICTIONARY if same_day else TERMS_TAG
            report_day = day if same_day else session
            evidence = "same_session" if same_day else "reported_contract_lifecycle"
            right, strike, under, prod = code[3], Decimal(code[4]), product + code[2], product.upper()
            item.update(terms_receipt=ref, settlement=str(prev))
            if sym in matched:
                original = earlier[product][sym]
                o, h, lo, c, settle, vol, oi, _ = normalize_bar(original)
                assert Decimal(str(settle)) == prev
                add_option(lane, (PARTIAL, sym, under, expiry, strike, right, day, o, h, lo, c, vol, None, "GFEX", prod,
                                  oi, settle, None, _val(original["delta"])), compare_id,
                           (source, report_day, ref, None, None, evidence), "clearPrice")
                state = "earlier_complete_native_bar_matched_next_settlement"
            elif sym in previous_bars and Decimal(str(previous_bars[sym][0])) == prev:
                assert previous_bars[sym][1] in (None, expiry)
                lane.add("cn", "option_bar_expiry_evidence", (PARTIAL, sym, day, "GFEX", prod, strike, right, expiry,
                                                              source, report_day, ref, None, None, evidence))
                lane.add("cn", "option_session_settlements", (PARTIAL, "GFEX", prod, sym, under, day, strike, right,
                                                              expiry, prev, "clearPrice", older_rid, ref, None))
                state = "existing_earlier_bar_with_dated_terms"
            else:
                lane.add("cn", "option_prior_settlements", (OFFICIAL, "GFEX", prod, sym, day, session, strike, right,
                                                            expiry, prev, "lastClear", later_rid, ref, None))
                state = "following_official_previous_settlement"
        item["state"] = state
        summary[state] += 1
    path = lane.evidence("instrument-date-outcomes.json", ledger)
    lane.status = dict(day=str(day), initially_withheld=len(remaining), counts=summary, outcomes=str(lane.shown(path)),
                       outcomes_sha256=lake.digest(path), utc=now())
    return lane
