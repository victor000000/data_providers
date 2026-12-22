"""Daily CN implied-volatility lanes derived only from the official exchange files.

One function per venue turns the dated CFFEX, CZCE, SHFE(+INE) and GFEX reports that
``exchanges.py`` retained into the ``screener-iv-<venue>`` lane: ``cn.iv_history``,
``history.iv_observations_v2`` and one ``history.source_receipts`` envelope per datasource
tag. Each function returns an unwritten :class:`stage.Lane` whose ``status`` attribute holds
the selection notes; the caller writes it with ``lane.write(home, lane.status)``.

The family roster fixes which products each venue may emit and the datasource tag and
method each must carry. It is an explicit input; ``ROSTER_SEED`` is the roster the
December 2026 runs used (the screener's ``ivr_2026-12-05`` report for release
``20261205T051940Z_01fca8c2``), checked in with its SHA-256.
"""
import csv
import json
import re
from collections import Counter, defaultdict
from datetime import date
from decimal import Decimal, InvalidOperation
from hashlib import sha256
from importlib.resources import files
from math import erf, exp, log, sqrt
from pathlib import Path
from xml.etree import ElementTree as ET

import pandas as pd

from data_providers import lake
from data_providers.compute.bs import implied_vol_batch
from data_providers.jobs.data_ops.cn_expiry import _from_calendar
from data_providers.jobs.history.build_iv_history_cn_bulk import series_from_year

from .exchanges import lane_folder, retained
from .run import now
from .stage import Lane

ROSTER_SEED = files("data_providers.seed").joinpath("cn_iv_families_20261205T051940Z_01fca8c2.csv")
ROSTER_SHA256 = "32aa8c8906a06a4e56ede19462e6a5d823851df6aa583b7af05e972d3de48c83"

CFFEX_TAG = "cffex_native_settlement_parity_forward_iv_v1"
CFFEX_METHOD = "european_index_black76_parity_forward_nearest30_atm_pair_r02_v1"
CFFEX_PRODUCTS = frozenset({"HO", "IO", "MO"})
CFFEX_CODE = re.compile(r"(HO|IO|MO)\d{4}-([CP])-(\d+)")
CZCE_CODE = re.compile(r"([A-Z]+)([0-9]{3})([CP])(\d+)")
SHFE_TAG = "shfe_native_most_traded_series_v1"
GFEX_TAG = "gfex_native_settlement_black76_parity_atm_v1"
GFEX_TERMS_TAG = "gfex_native_option_contract_info"
GFEX_CODE = re.compile(r"(ps|pt|pd)(\d\d)(\d\d)-([CP])-([0-9.]+)")
RATE = .02
RECORDED = "raw_checksum_verified"
DERIVED = "native_raw_checksum_verified_derived_daily_iv"


# ---------------------------------------------------------------- shared plumbing

def roster_families(roster=None):
    """Return ``({(venue, family): row}, {"path", "sha256"})`` for an explicit roster CSV.

    ``None`` selects the checked-in seed, whose digest must match ``ROSTER_SHA256``.
    """
    path = ROSTER_SEED if roster is None else Path(roster)
    data = path.read_bytes()
    digest = sha256(data).hexdigest()
    if roster is None and digest != ROSTER_SHA256:
        raise ValueError(f"Seed family roster digest {digest} != {ROSTER_SHA256}")
    rows = csv.DictReader(data.decode().splitlines())
    return {(r["venue"], r["family"]): r for r in rows}, dict(path=str(path), sha256=digest)


def _material(root, session, lane):
    note, raw, detail = retained(lane_folder(root, lane, session))
    return dict(receipt_path=note, raw_path=raw, endpoint=detail["endpoint"],
                received_at=detail["received_at"])


class _Builder:
    """A lane plus the roster checks every emitted observation must pass."""

    def __init__(self, home, root, session, release, roster, venue, out):
        self.session = date.fromisoformat(str(session))
        self.day = str(self.session)
        self.root = Path(root)
        self.families, roster_meta = roster_families(roster)
        self.lane = Lane(out or root, "screener-iv-" + venue, release)
        self.lane.status = dict(input_release=release, selections={}, notes=[], roster=roster_meta)

    def envelope(self, tag, provider, material, parameters):
        return self.lane.receipt("history", datasource_tag=tag, provider=provider,
                                 parameters=parameters, **material)

    def emit(self, venue, product, tag, method, iv, receipt, expiry=None, quality=RECORDED):
        family = self.families[venue, product]
        assert 0 < iv <= 5 and family["source"] == tag and family["typed_methods_seen"] == method
        d = self.session
        self.lane.add("cn", "iv_history", (d, product, expiry, iv, None, tag))
        self.lane.add("history", "iv_observations_v2", (
            f"CN:{venue}:{product}", product, "CN", venue, d, tag, tag, method, iv, None,
            (expiry - d).days if expiry else None, expiry, None, None, None, receipt["receipt_id"],
            receipt["raw_sha256"], self.lane.clock, quality, "cross_source_inconsistent", "not_compared"))

    def derived(self, venue, tag, method, material, choices, terms):
        receipt = self.envelope(tag, venue, material, dict(day=self.day, selection=choices, method=method, **terms))
        for row in choices:
            expiry = date.fromisoformat(row["expiry"])
            assert row["tenor"] == (expiry - self.session).days
            self.emit(venue, row["product"], tag, method, row["iv"], receipt, expiry, DERIVED)
        self.select(dict(selections=choices, source_receipt=str(material["receipt_path"]), terms=terms))

    def select(self, value):
        self.lane.status["selections"][self.day] = value

    def done(self):
        self.lane.status["utc"] = now()
        return self.lane


# ---------------------------------------------------------------- CFFEX

def cffex_groups(rows, reference, session):
    """Settled, traded HO/IO/MO legs 7-90 days out, keyed ``(product, expiry, strike)``.

    ``rows`` are the daily CSV records; ``reference`` maps INSTRUMENT_ID to the
    ``cffex-terms`` XML node. Every listed index option must appear in both files.
    """
    groups, seen = defaultdict(dict), set()
    stamp = f"{session:%Y%m%d}"
    for row in rows:
        code = row["合约代码"].strip()
        g = CFFEX_CODE.fullmatch(code)
        if not g:
            continue
        assert code not in seen
        seen.add(code)
        node = reference[code]
        assert (node.findtext("TRADING_DAY") == stamp and node.findtext("PRODUCT_ID") == g[1]
                and date.fromisoformat(node.findtext("OPEN_DATE")) <= session)
        expiry = date.fromisoformat(node.findtext("END_TRADING_DAY"))
        if not 7 <= (expiry - session).days <= 90:
            continue
        settle, volume = Decimal(row["今结算"]), int(Decimal(row["成交量"]))
        if settle > 0 and volume > 0:
            groups[g[1], expiry, float(g[3])][g[2]] = settle, code, volume
    assert seen == {k for k in reference if re.fullmatch(r"(HO|IO|MO)\d{4}-[CP]-\d+", k)}
    return groups


def cffex_choose(groups, session):
    """Per product, the Black-76 parity-forward pair nearest 30 days (then nearest ATM)."""
    chosen = {}
    for (product, expiry, strike), pair in sorted(groups.items()):
        if set(pair) != {"C", "P"}:
            continue
        call, put = (float(pair[k][0]) for k in ("C", "P"))
        tenor = (expiry - session).days
        t = tenor / 365
        forward = strike + (call - put) * exp(RATE * t)
        spot = forward * exp(-RATE * t)
        if spot <= 0:
            continue
        vols = implied_vol_batch([(call, spot, strike, t, RATE, True), (put, spot, strike, t, RATE, False)])
        if any(v is None or not 0 < v <= 5 for v in vols):
            continue
        iv = sum(vols) / 2
        d1 = (log(forward / strike) + .5 * iv * iv * t) / (iv * sqrt(t))
        d2 = d1 - iv * sqrt(t)

        def n(x):
            return (1 + erf(x / sqrt(2))) / 2
        calls = exp(-RATE * t) * (forward * n(d1) - strike * n(d2))
        puts = exp(-RATE * t) * (strike * n(-d2) - forward * n(-d1))
        err = max(abs(calls - call), abs(puts - put))
        assert err < .02
        rank = (abs(tenor - 30), abs(call - put), expiry, strike)
        value = dict(product=product, expiry=str(expiry), strike=strike, tenor=tenor, iv=iv, forward=forward,
                     contracts=[pair[k][1] for k in ("C", "P")], settlements=[call, put],
                     volume=[pair[k][2] for k in ("C", "P")], independent_price_error=err)
        if product not in chosen or rank < chosen[product][0]:
            chosen[product] = (rank, value)
    assert chosen.keys() == CFFEX_PRODUCTS
    return [x[1] for x in chosen.values()]


def cffex(home, root, session, release, roster=None, *, out=None):
    """``screener-iv-cffex``: HO/IO/MO parity-forward IV from the daily CSV and terms XML."""
    b = _Builder(home, root, session, release, roster, "cffex", out)
    mat = _material(root, b.session, "cffex")
    terms = _material(root, b.session, "cffex-terms")
    reference = {n.findtext("INSTRUMENT_ID"): n for n in ET.parse(terms["raw_path"]).getroot()}
    rows = csv.DictReader(mat["raw_path"].read_bytes().decode("gb18030").splitlines())
    choices = cffex_choose(cffex_groups(rows, reference, b.session), b.session)
    b.derived("CFFEX", CFFEX_TAG, CFFEX_METHOD, mat, choices,
              dict(terms_sha256=lake.digest(terms["raw_path"]), terms_receipt=str(terms["receipt_path"])))
    return b.done()


# ---------------------------------------------------------------- CZCE

def czce_frame(path, day):
    """The pipe-delimited daily option report as stripped strings, dated ``day``."""
    frame = pd.read_csv(path, skiprows=1, sep="|", dtype=str)
    frame.columns = frame.columns.str.strip()
    frame = frame.map(lambda v: v.strip() if isinstance(v, str) else v)
    frame["交易日期"] = day
    return frame


def czce_select(frame, reference, products, session):
    """Native-IV selections per product: ``({product: note}, sorted venue roster)``.

    The IV is the package ``series_from_year`` value (most-traded month, settlement-parity
    ATM strike, mean native C/P IV); the explicit pair and its terms are recomputed and
    cross-checked against it.
    """
    day = str(session)
    groups = defaultdict(list)
    for rec in frame.to_dict("records"):
        c = rec["合约代码"]
        match = CZCE_CODE.fullmatch(c) if isinstance(c, str) else None
        if match:
            groups[match[1]].append(rec)
    note = {}
    for prod in sorted(products):
        rs = groups[prod]
        out = series_from_year(pd.DataFrame(rs)) if rs else []
        if not out:
            note[prod] = dict(state="dated_native_report_no_valid_iv", contracts=len(rs))
            continue
        assert len(out) == 1 and out[0][0] == session
        if prod == "ZC":
            # akshare_zc_hist continuity: the recorded parser did not strip thousands
            # separators, so it agrees with the package parser only on comma-free fields.
            assert not any("," in str(r.get(k, "")) for r in rs for k in ("成交量(手)", "今结算", "隐含波动率"))
        months, pairs = Counter(), {}
        for r in rs:
            p, serial, side, k = CZCE_CODE.fullmatch(r["合约代码"]).groups()
            try:
                vol = Decimal(r["成交量(手)"].replace(",", ""))
            except (AttributeError, InvalidOperation):
                continue
            months[p + serial] += vol
            assert (p + serial, int(k), side) not in pairs
            pairs[p + serial, int(k), side] = r
        top = min(months, key=lambda v: (-months[v], v))
        valid = []
        for (month, k, side), call in pairs.items():
            put = pairs.get((month, k, "P"))
            if month != top or side != "C" or not put:
                continue
            try:
                gap = abs(Decimal(call["今结算"].replace(",", "")) - Decimal(put["今结算"].replace(",", "")))
            except (AttributeError, InvalidOperation):
                continue
            valid.append((gap, k, call, put))
        _, k, c, p = min(valid, key=lambda x: x[:2])
        values = []
        for leg in (c, p):
            try:
                values.append(Decimal(leg["隐含波动率"].replace(",", "")))
            except (AttributeError, InvalidOperation):
                pass
        iv = out[0][1]
        assert abs(float(sum(values) / (100 * len(values))) - iv) < 1e-12
        codes = [r["合约代码"] for r in (c, p)]
        termfacts = {}
        for code in codes:
            n = reference[code]
            first, expiry = n.findtext("FrstTrdDt"), n.findtext("ExpiryDt")
            assert n.findtext("PrdCd") == prod and n.findtext("ExchCd") == "XZCE" and first <= day <= expiry
            termfacts[code] = [first, expiry, n.findtext("UndlyCtrCd") or top]
        note[prod] = dict(state="qualified", iv=iv, month=top, strike=k, legs=codes, terms=termfacts,
                          contracts=len(rs), native_iv_pct=[str(v) for v in values])
    return note, sorted(groups)


def czce(home, root, session, release, roster=None, *, out=None):
    """``screener-iv-czce``: native exchange IV at the parity-ATM strike, one receipt per tag."""
    b = _Builder(home, root, session, release, roster, "czce", out)
    native = _material(root, b.session, "czce-options")
    terms = _material(root, b.session, "czce-option-reference")
    assert b.day in native["raw_path"].read_text(encoding="utf-8-sig").splitlines()[0]
    reference = {n.findtext("CtrCd"): n for n in ET.parse(terms["raw_path"]).getroot()}
    products = [p for v, p in b.families if v == "CZCE"]
    note, roster = czce_select(czce_frame(native["raw_path"], b.day), reference, products, b.session)
    terms_sha = lake.digest(terms["raw_path"])
    b.select(dict(selections=note, terms=str(terms["receipt_path"]), terms_sha256=terms_sha, venue_roster=roster))
    for tag in sorted({v["source"] for (venue, _), v in b.families.items() if venue == "CZCE"}):
        matched = {p: r for p, r in note.items() if r["state"] == "qualified" and b.families["CZCE", p]["source"] == tag}
        if not matched:
            continue
        method = "legacy_recorded/" + tag
        receipt = b.envelope(tag, "CZCE", native, dict(day=b.day, method=method, selection=matched,
                                                       terms_sha256=terms_sha, terms_receipt=str(terms["receipt_path"])))
        for prod, v in matched.items():
            [expiry] = {v["terms"][leg][1] for leg in v["legs"]}
            b.emit("CZCE", prod, tag, method, v["iv"], receipt, date.fromisoformat(expiry))
    return b.done()


# ---------------------------------------------------------------- SHFE / INE

def shfe_select(document, venues, day, notes):
    """Per product, the native SIGMA of the series with the greatest option volume.

    ``document`` is the report parsed with ``parse_float=Decimal``; ``venues`` maps a
    product to its single SHFE/INE venue. Equal top volumes with distinct SIGMA, and a
    product ``venues`` does not carry, are noted and skipped.
    """
    inputs = defaultdict(list)
    for entry in document["o_cursigma"]:
        assert entry["PRODUCTID"].strip().endswith("_o")
        product = entry["PRODUCTID"].strip()[:-2].upper()
        try:
            value = Decimal(str(entry["SIGMA"]).strip().replace(",", ""))
            volume = Decimal(str(entry["VOLUME"]).strip().replace(",", ""))
        except InvalidOperation:
            continue
        if value.is_finite() and 0 < value <= 5 and volume.is_finite():
            inputs[product].append((volume, value, entry["INSTRUMENTID"].strip()))
    selections = []
    for product, rows in sorted(inputs.items()):
        top = max(row[0] for row in rows)
        selected = [r for r in rows if r[0] == top]
        if len({r[1] for r in selected}) != 1:
            notes.append(dict(source=SHFE_TAG, product=product, day=day, reason="equal_top_volume_distinct_sigma"))
            continue
        _, value, instrument = selected[0]
        assert re.fullmatch(product + r"\d{4}", instrument.upper())
        if product not in venues:
            notes.append(dict(source=SHFE_TAG, product=product, day=day, reason="product_not_in_release_map"))
            continue
        selections.append(dict(venue=venues[product], product=product, native_series=instrument,
                               iv=str(value), volume=str(top)))
    return selections


def shfe_contracts(document):
    """Listed option contracts per upper-case product group in the report."""
    return Counter(r["PRODUCTGROUPID"].strip().upper() for r in document["o_curinstrument"]
                   if str(r.get("INSTRUMENTID", "")).strip()
                   and re.fullmatch(r"[a-z]+\d{4}[CP][0-9.]+", str(r["INSTRUMENTID"]).strip(), re.IGNORECASE))


def shfe_venues(home, release):
    with lake.connect_store(home, "cn", backend="parquet", release=release) as db:
        return dict(db.execute("""SELECT product,min(venue) FROM cn_product_map WHERE venue IN ('SHFE','INE')
                   GROUP BY product HAVING count(DISTINCT venue)=1""").fetchall())


def shfe_expiries(root, session):
    """``{native series: option expiry}`` from the session's validated SHFE option parameter report.

    Empty when the report was not retained; a series whose contracts disagree is left out.
    """
    folder = Path(root) / "shfe-masters" / str(session)
    note = folder / "result.json"
    if not note.is_file() or json.loads(note.read_bytes())["state"] != "downloaded_validated":
        return {}
    _, raw, _ = retained(folder)
    found = defaultdict(set)
    for t in json.loads(Path(raw).read_bytes())["OptionContractBaseInfo"]:
        series = re.match(r"[a-z]+\d{4}", t["INSTRUMENTID"].strip().lower())
        if series:
            found[series[0]].add(date.fromisoformat(t["EXPIREDATE"]))
    return {k: next(iter(v)) for k, v in found.items() if len(v) == 1}


def shfe(home, root, session, release, roster=None, *, out=None, venues=None):
    """``screener-iv-shfe``: SHFE and INE native most-traded-series SIGMA.

    ``venues`` (product -> SHFE/INE) defaults to the release's ``cn_product_map``.
    """
    b = _Builder(home, root, session, release, roster, "shfe", out)
    native = _material(root, b.session, "shfe-options")
    result = json.loads(native["receipt_path"].read_bytes())
    notes = b.lane.status["notes"]
    if result["state"] != "downloaded_validated":
        notes.append(dict(source=SHFE_TAG, day=b.day, reason=result["state"]))
        return b.done()
    document = json.loads(native["raw_path"].read_bytes(), parse_float=Decimal)
    assert document["report_date"] == f"{b.session:%Y%m%d}" and document["o_code"] == "0000"
    selections = shfe_select(document, venues if venues is not None else shfe_venues(home, release), b.day, notes)
    contracts = shfe_contracts(document)
    accepted = []
    if selections:
        method = "legacy_recorded/" + SHFE_TAG
        receipt = b.envelope(SHFE_TAG, "SHFE", native, dict(day=b.day, method_id=method, selection=selections))
        expiries = shfe_expiries(root, b.session)
        for r in selections:
            venue, product = r["venue"], r["product"]
            assert (venue, product) in b.families and b.families[venue, product]["source"] == SHFE_TAG
            assert contracts[product] > 0
            expiry = expiries.get(r["native_series"].lower())
            assert expiry is None or expiry >= b.session
            b.emit(venue, product, SHFE_TAG, method, float(r["iv"]), receipt, expiry)
            accepted.append(f"CN:{venue}:{product}")
    b.select(dict(accepted=accepted, venue_roster=contracts, source_receipt=str(native["receipt_path"])))
    return b.done()


# ---------------------------------------------------------------- GFEX

def gfex_choose(session, groups, activity):
    """Per product, the most active expiry's settlement-parity ATM pair, Black-76 at r=2%."""
    expiry_pairs = defaultdict(list)
    for (p, e, k), pair in groups.items():
        if pair.keys() == {"C", "P"} and min(pair["C"][2], pair["P"][2]) > 0:
            expiry_pairs[p, e].append((abs(pair["C"][0] - pair["P"][0]), k, pair))
    candidates = defaultdict(list)
    for (p, e), options in expiry_pairs.items():
        _, strike, pair = min(options, key=lambda row: row[:2])
        call, put = (float(pair[k][0]) for k in ("C", "P"))
        tenor = (e - session).days
        t = tenor / 365
        disc = exp(-RATE * t)
        forward = strike + (call - put) / disc
        spot = forward * disc
        vols = implied_vol_batch([(call, spot, strike, t, RATE, True), (put, spot, strike, t, RATE, False)])
        if any(v is None or not 0 < v <= 5 for v in vols):
            continue
        iv = sum(vols) / 2
        sigma = iv * sqrt(t)
        d1 = (log(forward / strike) + sigma * sigma / 2) / sigma
        d2 = d1 - sigma
        theoretical = disc * (forward * (1 + erf(d1 / sqrt(2))) / 2 - strike * (1 + erf(d2 / sqrt(2))) / 2)
        assert abs(theoretical - call) < .02
        rank = (-activity[p, e], e, strike)
        candidates[p].append((rank, dict(product=p, expiry=str(e), strike=strike, tenor=tenor, iv=iv, forward=forward,
                                         contracts=[pair[k][1] for k in ("C", "P")], settlements=[call, put],
                                         independent_price_error=abs(theoretical - call))))
    return [min(rows, key=lambda row: row[0])[1] for rows in candidates.values()]


def gfex_select(records, terms, calendar, session):
    """PD/PS/PT selections whose pair agrees with and is covered by the contract terms.

    ``terms`` maps contract ID to ``(start, end)`` trade dates. PS expiries follow the
    exchange calendar rule, and a PS series whose listed end date disagrees with it is
    withheld; PD/PT take the single expiry the terms list for the series.
    """
    series = defaultdict(set)
    for code, (start, expiry) in terms.items():
        if "-" in code:
            series[code.split("-")[0]].add(expiry)
    groups, activity, exact, obs = defaultdict(dict), Counter(), defaultdict(dict), Counter()
    for r in records:
        code = str(r["delivMonth"])
        g = GFEX_CODE.fullmatch(code)
        if not g:
            continue
        product, year, month, expiry = g[1].upper(), 2000 + int(g[2]), int(g[3]), None
        if product == "PS":
            expiry = _from_calendar("GFEX", calendar, year if month > 1 else year - 1, month - 1 if month > 1 else 12)
        if expiry is None:
            candidates = series[code.split("-")[0]]
            if not candidates and (date(year, month, 1) - session).days > 110:
                continue
            [expiry] = candidates
        # Retained terms can predate a holiday notice that moves the calendar-rule expiry.
        # Such a PS series still ranks by activity, but is not published until the two agree.
        agreed = code not in terms or expiry == terms[code][1]
        assert code not in terms or terms[code][0] <= session
        assert agreed or product == "PS"
        if not 0 < (expiry - session).days <= 75:
            continue
        price, vol = Decimal(str(r["clearPrice"])), int(r["volumn"])
        if price <= 0:
            continue
        key = (product, expiry, float(g[5]))
        assert g[4] not in groups[key]
        groups[key][g[4]] = price, code, vol
        activity[product, expiry] += vol
        if agreed and (code in terms or product == "PS"):
            exact[key][g[4]] = price, code, vol
            obs[product, expiry] += vol
    chosen, checked = gfex_choose(session, groups, activity), gfex_choose(session, exact, obs)
    return [x for x in chosen if x in checked and all(code in terms for code in x["contracts"])]


def gfex_terms_receipt(home, release, raw_path=None):
    """The retained GFEX option contract-info receipt the release indexes (exactly one).

    Returns ``(receipt_id, raw_path, raw_sha256)`` after checking both retained digests.
    """
    query = "SELECT receipt_id,raw_path,original_receipt_path,original_receipt_sha256,raw_sha256 FROM source_receipts WHERE datasource_tag=?"
    args = [GFEX_TERMS_TAG]
    if raw_path is not None:
        query += " AND raw_path=?"
        args.append(str(raw_path))
    with lake.connect_store(home, "history", backend="parquet", release=release) as db:
        [(rid, raw, note, note_sha, sha)] = db.execute(query, args).fetchall()
    assert lake.digest(Path(raw)) == sha and lake.digest(Path(note)) == note_sha
    return rid, Path(raw), sha


def cn_calendar(home, release):
    with lake.connect_store(home, "reference", backend="parquet", release=release) as db:
        return [v for v, in db.execute("SELECT DISTINCT day FROM calendar WHERE venue='CN' AND is_open ORDER BY 1").fetchall()]


def gfex(home, root, session, release, roster=None, *, out=None, terms_raw_path=None):
    """``screener-iv-gfex``: PD/PS/PT settlement Black-76 parity-ATM IV.

    Contract terms come from the release's retained ``gfex_native_option_contract_info``
    receipt (``terms_raw_path`` selects one when the release holds several).
    """
    b = _Builder(home, root, session, release, roster, "gfex", out)
    folder = lane_folder(root, "gfex-options", b.session)
    if not (folder / "result.json").is_file() or json.loads((folder / "result.json").read_bytes())["state"] != "downloaded_validated":
        b.select(dict(state="source_not_complete", evidence=str(Path(root) / "gfex/continuation-status.json")))
        return b.done()
    mat = _material(root, b.session, "gfex-options")
    raw = json.loads(mat["raw_path"].read_bytes())
    assert raw["param"] == {"trade_date": [f"{b.session:%Y%m%d}"], "trade_type": ["1"]}
    rid, terms_path, sha = gfex_terms_receipt(home, release, terms_raw_path)
    terms = {r["contractId"]: (date.fromisoformat(r["startTradeDate"]), date.fromisoformat(r["endTradeDate"]))
             for r in json.loads(terms_path.read_bytes())["data"]}
    qualified = gfex_select(raw["data"], terms, cn_calendar(home, release), b.session)
    b.derived("GFEX", GFEX_TAG, GFEX_TAG, mat, qualified, dict(terms_sha256=sha, terms_receipt_id=rid))
    return b.done()


VENUES = {"cffex": cffex, "czce": czce, "shfe": shfe, "gfex": gfex}
