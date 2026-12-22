"""Stage one session's official CFFEX, CZCE, SHFE/INE and GFEX daily reports into typed cn rows.

Ports the December 5 ``markets(venue)`` stage (driven by the December 9 ``exchange-<venue>``
steps) as pure functions over retained receipts. Inputs are the dated lanes retained by
``exchanges.acquire_venue`` plus, for GFEX, the contract dictionary retained by
``acquire_gfex_terms`` (``gfex-terms`` or its per-product fallback ``gfex-product-terms``).

Tables: ``futures_daily``, ``futures_daily_observations``, ``futures_session_settlements``,
``option_bars``, ``option_bar_expiry_evidence``, ``option_session_settlements``,
``option_contract_snapshots`` and ``source_receipts`` in the ``cn`` store.
"""
import codecs
import csv
import io
import json
import math
import re
from collections import defaultdict
from contextlib import ExitStack
from datetime import date, datetime
from decimal import Decimal
from email.parser import Parser
from email.utils import parsedate_to_datetime
from pathlib import Path
from xml.etree import ElementTree as ET

import requests

from data_providers import lake
from data_providers.providers.cffex_history import futures_daily as cffex_futures
from data_providers.providers.cffex_history import number as cffex_number

from .exchanges import retained
from .run import SHANGHAI, locked, now, read, save
from .stage import Lane

VENUES = ("cffex", "czce", "shfe", "gfex")
SOURCES = {"czce": "czce_official_daily", "gfex": "gfex_official_daily", "shfe": "shfe_official_daily"}
NATIVE_FIELDS = {
    "czce": ("今开盘", "最高价", "最低价", "今收盘", "今结算", "成交量(手)", "持仓量", "昨结算"),
    "gfex": ("open", "high", "low", "close", "clearPrice", "volumn", "openInterest", "lastClear"),
    "shfe": ("OPENPRICE", "HIGHESTPRICE", "LOWESTPRICE", "CLOSEPRICE", "SETTLEMENTPRICE", "VOLUME",
             "OPENINTEREST", "PRESETTLEMENTPRICE"),
}
FUTURE_CODE = re.compile(r"([A-Z]+)[0-9](?:0[1-9]|1[0-2])")
CZCE_OPTION = re.compile(r"([A-Z]+)([0-9])([0-9]{2})(MS)?([CP])([0-9]+(?:\.[0-9]+)?)")
GFEX_OPTION = re.compile(r"([a-z]+)([0-9]{4})(MS)?-([CP])-([0-9]+(?:\.[0-9]+)?)", re.IGNORECASE)
CFFEX_OPTION = re.compile(r"(HO|IO|MO)([0-9]{4})-([CP])-([0-9]+(?:\.[0-9]+)?)")
SHFE_OPTION = re.compile(r"([a-z]+[0-9]{4})([CP])([0-9]+(?:[.][0-9]+)?)")
GFEX_TERM = re.compile(r"([a-z]+)([0-9]{4})-([CP])-([0-9]+(?:[.][0-9]+)?)")
SHFE_FUTURE_FIELDS = NATIVE_FIELDS["shfe"] + ("OPENINTERESTCHG", "TURNOVER")
SHFE_OPTION_FIELDS = SHFE_FUTURE_FIELDS + ("DELTA",)
GFEX_TERMS_TAG = "gfex_native_option_contract_info"
GFEX_TERMS = "http://www.gfex.com.cn/u/interfacesWebTtQueryContractInfo/loadList"
GFEX_TERMS_REFERER = "http://www.gfex.com.cn/gfex/hyxx/ywtt.shtml"
GFEX_TERMS_MAX_BYTES = 13_000_000
DELTA_NOTE = "source delta outside range; original retained"
UNVERIFIED_NOTE = "option bars with unverified expiry"


# ---------------------------------------------------------------- native parsing


def val(x):
    """Exchange text value as Decimal; blank and dash markers are missing."""
    return None if x is None or str(x).strip() in ("", "-", "--") else Decimal(str(x).strip().replace(",", ""))


def shfe_number(value):
    if value is None or str(value).strip() in ("", "-", "--"):
        return None
    result = Decimal(str(value).strip().replace(",", ""))
    assert result.is_finite()
    return result


def normalize_bar(raw, fields, family):
    """(open, high, low, close, settle, volume, oi, prior settle); GFEX 0/0/0 means no trade."""
    values = tuple(val(raw[k]) for k in fields)
    a, b, c, close, settle, volume, oi, prior = values
    assert volume is not None and oi is not None and min(volume, oi) >= 0
    assert volume == int(volume) and oi == int(oi)
    if family == "gfex" and a == b == c == 0:
        a = b = c = None
    return a, b, c, close, settle, volume, oi, prior


def czce_table(raw):
    stream = io.StringIO(Path(raw).read_bytes().decode("utf-8-sig"), newline="")
    next(stream)
    reader = csv.DictReader(stream, delimiter="|")
    reader.fieldnames = [x.strip() for x in reader.fieldnames]
    yield from reader


def outright(raw, family, session):
    """Yield (contract, product, native row) for the CZCE or GFEX futures report."""
    if family == "czce":
        for row in czce_table(raw):
            code = row["合约代码"].strip()
            match = FUTURE_CODE.fullmatch(code)
            if match:
                yield code, match[1], row
        return
    body = json.loads(Path(raw).read_bytes(), parse_float=Decimal)
    assert body["param"] == {"trade_date": [f"{session:%Y%m%d}"], "trade_type": ["0"]}
    for row in body["data"]:
        month = str(row["delivMonth"] or "").strip()
        if re.fullmatch(r"[0-9]{4}", month):
            product = row["varietyOrder"].upper()
            yield product + month, product, row


def option_records(raw, family, session):
    """Yield (contract, product, underlying, side, strike, native row) for CZCE or GFEX options."""
    if family == "czce":
        for row in czce_table(raw):
            code = row["合约代码"].strip()
            match = CZCE_OPTION.fullmatch(code)
            if match:
                p, y, mm, _serial, side, strike = match.groups()
                yield code, p, p + y + mm, side, val(strike), row
        return
    body = json.loads(Path(raw).read_bytes(), parse_float=Decimal)
    assert body["param"] == {"trade_date": [f"{session:%Y%m%d}"], "trade_type": ["1"]}
    for row in body["data"]:
        code = str(row["delivMonth"] or "").strip()
        match = GFEX_OPTION.fullmatch(code)
        if match:
            root, month, _serial, side, strike = match.groups()
            assert row["varietyOrder"].lower() == root.lower()
            yield code, root.upper(), root.lower() + month, side, val(strike), row


def shfe_futures(raw, session):
    """SHFE/INE outright rows ``{name: (product, 10 values)}`` checked against native subtotals."""
    data = json.loads(Path(raw).read_bytes(), parse_float=Decimal)
    assert str(data["report_date"]).replace("-", "") == f"{session:%Y%m%d}"
    assert data["o_code"] in (0, "0000")
    rows, subtotal, measures = {}, {}, {}
    for line in data["o_curinstrument"]:
        month = str(line.get("DELIVERYMONTH", "")).strip()
        kind = str(line.get("PRODUCTID", "")).strip().lower()
        if month == "小计":
            assert kind not in subtotal
            subtotal[kind] = tuple(shfe_number(line[key]) for key in ("VOLUME", "OPENINTEREST", "OPENINTERESTCHG"))
            continue
        if month in ("", "合计"):
            continue
        if not re.fullmatch("[a-z]+_f", kind):
            assert kind == "sc_tas" or (month == "efp" and re.fullmatch("[a-z]+efp", kind)), (session, kind, month)
            continue
        assert re.fullmatch(r"[0-9]{4}", month) and 1 <= int(month[2:]) <= 12
        vals = tuple(shfe_number(line.get(k)) for k in SHFE_FUTURE_FIELDS)
        op, hi, lo, close, settle, volume, oi, prior, oi_change, amount = vals
        assert all(v is None or v >= 0 for v in (op, hi, lo, close, settle, volume, oi, prior, amount))
        assert volume is None or volume == int(volume)
        assert all(v is not None and v == int(v) for v in (oi, oi_change))
        assert hi is None or lo is None or hi >= lo
        product = kind[:-2]
        assert product == str(line.get("PRODUCTGROUPID", product)).strip().lower()
        name = product + month
        assert name not in rows
        rows[name] = (product, vals)
        previous = measures.get(kind, (0, 0, 0))
        measures[kind] = tuple(a + b for a, b in zip(previous, (volume or 0, oi, oi_change), strict=True))
    assert rows and measures.keys() <= subtotal.keys()
    for product, observed in measures.items():
        shown = subtotal[product]
        assert shown[:2] == observed[:2]
        if shown[2] is None:
            assert all(values[8] == values[6] for root, values in rows.values() if root + "_f" == product)
        else:
            assert shown[2] == observed[2]
    totals = {str(line.get("PRODUCTID", "")).strip().lower(): shfe_number(line.get("VOLUME"))
              for line in data["o_curproduct"]}
    assert all(totals[k] == v[0] for k, v in measures.items())
    return rows


def _shfe_summary(row):
    return tuple(shfe_number(row[k]) for k in ("VOLUME", "OPENINTEREST", "OPENINTERESTCHG", "TURNOVER"))


def _shfe_checks(source_values, target, count):
    assert source_values[:2] == tuple(value or 0 for value in target[:2]), (source_values[:2], target[:2])
    if target[2] is None:
        assert source_values[2] == source_values[1]
    else:
        assert source_values[2] == target[2]
    assert abs(source_values[3] - (target[3] or 0)) <= Decimal(".001") * (count + 1), (source_values, target)


def shfe_options(raw, session):
    """SHFE/INE option rows ``{name: (underlying, side, strike, 11 values)}`` and product sigma,
    checked against the native per-product and per-underlying subtotals."""
    document = json.loads(Path(raw).read_bytes(), parse_float=Decimal)
    assert document["o_code"] in (0, "0000")
    assert str(document["report_date"]).replace("-", "") == f"{session:%Y%m%d}"
    rosters, groups, subtotals = {}, defaultdict(list), {}
    for record in document["o_curinstrument"]:
        name = record["INSTRUMENTID"].strip()
        if name == "小计":
            product = record["PRODUCTID"].strip()
            assert product not in subtotals
            subtotals[product] = _shfe_summary(record)
        if name in ("", "小计", "合计"):
            continue
        match = SHFE_OPTION.fullmatch(name)
        assert match and name not in rosters
        underlying, side, strike = match.groups()
        assert record["UNDERLYINGINSTRID"].strip() == underlying
        assert record["PRODUCTID"].strip() == underlying[:-4] + "_o"
        assert Decimal(strike) == shfe_number(record["STRIKEPRICE"])
        assert str(record["OPTIONSTYPE"]) == ("1" if side == "C" else "2")
        values = tuple(shfe_number(record[field]) for field in SHFE_OPTION_FIELDS)
        _op, hi, lo, cl, settle, volume, oi, _previous, change, amount, _delta = values
        assert all(value is not None and value >= 0 for value in (cl, settle, oi))
        assert all(value is None or value >= 0 for value in (volume, amount))
        assert hi is None or lo is None or hi >= lo
        assert volume is None or volume == int(volume)
        assert oi == int(oi) and change is not None and change == int(change)
        rosters[name] = (underlying, side, Decimal(strike), values)
        groups[underlying].append((volume or 0, oi, change, amount or 0))
    assert rosters and subtotals.keys() == {key[:-4] + "_o" for key in groups}
    for product, subtotal in subtotals.items():
        members = [row for key, items in groups.items() if key[:-4] + "_o" == product for row in items]
        _shfe_checks(tuple(map(sum, zip(*members, strict=True))), subtotal, len(members))
    sigma = {}
    for entry in document["o_cursigma"]:
        under = entry["INSTRUMENTID"].strip()
        if under in ("", "小计", "合计"):
            continue
        assert under in groups and under not in sigma
        tape = groups[under]
        _shfe_checks(tuple(map(sum, zip(*tape, strict=True))), _shfe_summary(entry), len(tape))
        sigma[under] = shfe_number(entry["SIGMA"])
        assert sigma[under] is None or sigma[under] >= 0
    assert sigma.keys() == groups.keys()
    return rosters, sigma


# ---------------------------------------------------------------- parent-release context


# SHFE-group products the exchange has listed that the parent product map does not carry yet.
# A product in neither place still fails, so a new listing is reviewed before it is staged.
# CM: corrugated medium futures and options, SHFE notice of 2026-11-27, first traded 2026-12-18.
SHFE_GROUP_LISTINGS = {"CM": ("SHFE", "CN:SHFE:CM")}


def parent_context(home, release, session, venue):
    """Read what the parent release contributes to one venue's stage.

    Returns ``(venue_of, canonical, proven)``:
    ``venue_of`` maps SHFE-group products to SHFE or INE (product map, plus the last parent
    session's single-venue observations for futures-only products such as EC and WR);
    ``canonical`` maps SHFE-group option products to their canonical asset;
    ``proven`` maps (venue, contract) to the latest (expiry, evidence) reported before the
    session for contracts expiring on or after it (GFEX and SHFE/INE only).
    """
    session = date.fromisoformat(str(session))
    venue_of, canonical, proven = {}, {}, {}
    if venue not in ("gfex", "shfe"):
        return venue_of, canonical, proven
    with lake.connect_store(home, "cn", backend="parquet", release=release) as db:
        db.execute("SET threads=1")
        if venue == "shfe":
            venue_of = dict(db.execute("""SELECT upper(product),min(venue) FROM futures_daily_observations
                WHERE venue IN ('SHFE','INE') AND day=(SELECT max(day) FROM futures_daily_observations
                    WHERE venue IN ('SHFE','INE') AND day<?)
                GROUP BY 1 HAVING count(DISTINCT venue)=1""", [session]).fetchall())
            for p, v, c in db.execute("SELECT upper(product),venue,canonical FROM cn_product_map "
                                      "WHERE venue IN ('SHFE','INE')").fetchall():
                assert venue_of.get(p, v) == v
                venue_of[p] = v
                canonical[p] = c
            for p, (v, c) in SHFE_GROUP_LISTINGS.items():
                assert venue_of.setdefault(p, v) == v and canonical.setdefault(p, c) == c
        venues = ["GFEX"] if venue == "gfex" else ["SHFE", "INE"]
        rows = db.execute("""SELECT venue,contract,expiry,expiry_source,report_day,expiry_receipt_id,
                corroborating_report_day,corroborating_receipt_id,evidence_method
            FROM option_bar_expiry_evidence WHERE venue=ANY(?) AND expiry>=? AND day<?
            QUALIFY row_number() OVER(PARTITION BY venue,contract ORDER BY report_day DESC,day DESC)=1""",
                          [venues, session, session]).fetchall()
    proven = {(v, code): (exp, (s, rd, rid, cd, cr, method)) for v, code, exp, s, rd, rid, cd, cr, method in rows}
    return venue_of, canonical, proven


# ---------------------------------------------------------------- staging


def _envelope(lane, tag, provider, ret, params):
    note, raw, r = ret
    return lane.receipt("cn", datasource_tag=tag, provider=provider, receipt_path=note, raw_path=raw,
                        endpoint=r["endpoint"], received_at=r["received_at"], parameters=params)["receipt_id"]


def _futbar(lane, bar, rid, field):
    venue, p, contract, d, o, hi, lo, close, settle, v, oi, tag = bar
    assert all(x is None or math.isfinite(x) and x >= 0 for x in (o, hi, lo, close, settle, v, oi))
    assert hi is None or lo is None or hi >= lo
    lane.add("cn", "futures_daily", bar)
    lane.add("cn", "futures_daily_observations", (*bar, rid, None, "raw_checksum_verified"))
    if settle and settle > 0:
        lane.add("cn", "futures_session_settlements", (venue, p, contract, d, tag, settle, field, rid, None))


def _option(lane, bar, rid, expiry_proof, native_settle):
    tag, code, under, expiry, k, side, d, o, h, l, c, vol, _vwap, v, p, oi, settle, _iv, delta = bar
    assert side in ("C", "P") and k > 0
    assert all(x is None or math.isfinite(x) and x >= 0 for x in (o, h, l, c, vol, oi, settle))
    assert h is None or l is None or h >= l
    if delta is not None and abs(delta) > 1:
        assert tag in ("shfe_official_daily", "czce_official_daily")
        lane.notes[DELTA_NOTE] += 1
        bar = (*bar[:-1], None)
    lane.add("cn", "option_bars", bar)
    if expiry_proof:
        assert expiry and expiry >= d
        es, rd, er, cd, cr, method = expiry_proof
        lane.add("cn", "option_bar_expiry_evidence", (tag, code, d, v, p, k, side, expiry, es, rd, er, cd, cr, method))
        if settle is not None and settle > 0:
            lane.add("cn", "option_session_settlements",
                     (tag, v, p, code, under, d, k, side, expiry, settle, native_settle, rid, er, None))
    elif expiry is None:
        lane.notes[UNVERIFIED_NOTE] += 1


def _validated(folder):
    path = Path(folder) / "result.json"
    return path.is_file() and read(path)["state"] == "downloaded_validated"


def gfex_term_sources(root, session):
    """Validated GFEX dictionary folders: the whole dictionary, else the per-product fallback."""
    root = Path(root)
    if _validated(root / "gfex-terms"):
        return [root / "gfex-terms"]
    status = root / "gfex-product-terms" / "status.json"
    if not status.is_file():
        return []
    detail = read(status)
    assert detail["session"] == str(session)
    return [root / "gfex-product-terms" / product for product, state in detail["outcomes"].items()
            if state == "downloaded_validated"]


def _gfex_master(lane, sources):
    master = {}
    for fresh in sources:
        rt = retained(fresh)
        report = read(rt[1])
        report_day = date.fromisoformat(rt[2]["report_day"])
        ids = [item["contractId"] for item in report["data"]]
        assert len(ids) == len(set(ids))
        rr = _envelope(lane, GFEX_TERMS_TAG, "GFEX", rt, dict(
            dataset="cn_option_contract_snapshots", day=str(report_day), contract_ids=sorted("GFEX:" + i for i in ids)))
        for item in report["data"]:
            code = item["contractId"]
            parsed = GFEX_TERM.fullmatch(code)
            assert parsed and item["tradeType"].strip() == "1" and item["varietyOrder"] == parsed[1]
            assert item["unit"] > 0 and item["tick"] > 0
            pr, month, side, strike = parsed.groups()
            strike, pr = Decimal(strike), pr.upper()
            assert code not in master
            if fresh.parent.name == "gfex-product-terms":
                assert parsed[1] == fresh.name and report["param"]["variety"] == [fresh.name]
            listed, expiry = map(date.fromisoformat, (item["startTradeDate"], item["endTradeDate"]))
            assert listed <= expiry and int(item["unit"]) == item["unit"]
            master[code] = (pr, month, side, strike, listed, expiry, report_day, GFEX_TERMS_TAG, rr)
            lane.add("cn", "option_contract_snapshots", (
                "GFEX", code, code, "CN:GFEX:" + pr, report_day, expiry, expiry, None, None, side, strike,
                int(item["unit"]), None, None, None, None, None, None, None, GFEX_TERMS_TAG, rr,
                rt[2]["raw_sha256"], rt[2]["received_at"], None, None, json.dumps(item, ensure_ascii=False),
                "source_receipt_linked"))
    return master


def _stage_cffex(lane, dest, d):
    data = retained(dest / "cffex")
    ds, stamp = str(d), f"{d:%Y%m%d}"
    records = cffex_futures(data[1].read_bytes(), d)
    ftag, otag, rtag = "cffex_official_daily", "cffex_official_index_option_daily", "cffex_official_option_parameters"
    fid = _envelope(lane, ftag, "CFFEX", data, dict(dataset="cn_daily", day=ds,
                                                     contract_ids=["CFFEX:" + b[2] for b in records]))
    for bar in records:
        _futbar(lane, bar, fid, "今结算")
    native = list(csv.DictReader(io.StringIO(data[1].read_bytes().decode("gb18030"))))
    opt = {r["合约代码"].strip(): r for r in native if CFFEX_OPTION.fullmatch(r["合约代码"].strip())}
    ref = retained(dest / "cffex-terms")
    master = {n.findtext("INSTRUMENT_ID"): {v.tag: v.text for v in n} for n in ET.parse(ref[1]).getroot()}
    assert set(master) == set(opt) | {bar[2] for bar in records}
    oid = _envelope(lane, otag, "CFFEX", data, dict(dataset="cn_option_bars", day=ds, contract_ids=sorted(opt)))
    tid = _envelope(lane, rtag, "CFFEX", ref, dict(dataset="cn_option_contract_snapshots", day=ds,
                                                    contract_ids=sorted("CFFEX:" + s for s in opt)))
    for code, row in opt.items():
        product, month, side, strike = CFFEX_OPTION.fullmatch(code).groups()
        t = master[code]
        expiry, strike = date.fromisoformat(t["END_TRADING_DAY"]), Decimal(strike)
        assert t["TRADING_DAY"] == stamp and t["PRODUCT_ID"] == product and t["INSTRUMENT_MONTH"] == month
        assert date.fromisoformat(t["OPEN_DATE"]) <= d <= expiry
        o, h, l, c, v, oi, settle, delta = [cffex_number(row[k]) for k in
                                            ("今开盘", "最高价", "最低价", "今收盘", "成交量", "持仓量", "今结算", "Delta")]
        lane.add("cn", "option_contract_snapshots", (
            "CFFEX", code, code, "CN:CFFEX:" + product, d, expiry, expiry, None, None, side, strike, 100, None,
            None, None, None, None, None, None, rtag, tid, ref[2]["raw_sha256"], ref[2]["received_at"], None, None,
            json.dumps(t, ensure_ascii=False), "source_receipt_linked"))
        _option(lane, (otag, code, product, expiry, strike, side, d, o, h, l, c, v, None, "CFFEX", product, oi,
                       settle, None, delta), oid, (rtag, d, tid, None, None, "same_session"), "今结算")


def fill(lane, root, session, venue, context, gfex_terms=None):
    """Add one venue's staged rows for ``session`` to ``lane`` from receipts retained under ``root``.

    ``context`` is ``parent_context(...)``; ``gfex_terms`` overrides ``gfex_term_sources``.
    """
    session = date.fromisoformat(str(session))
    root = Path(root)
    venue_of, canonical, proven = context
    meta = read(root / venue / "status.json")
    assert meta["release"] == lane.release, (meta["release"], lane.release)
    master = {}
    if venue == "gfex":
        sources = gfex_term_sources(root, session) if gfex_terms is None else gfex_terms
        master = _gfex_master(lane, sources)
    d, ds, stamp = session, str(session), f"{session:%Y%m%d}"
    dest = root / venue / ds
    if not dest.is_dir():
        return lane
    if venue == "cffex":
        _stage_cffex(lane, dest, d)
        return lane
    tag, native_settle = SOURCES[venue], NATIVE_FIELDS[venue][4]

    def exchange(p):
        return venue_of[p] if venue == "shfe" else venue.upper()

    if not _validated(dest / f"{venue}-futures"):
        return lane
    f = retained(dest / f"{venue}-futures")
    if venue == "shfe":
        fut = {code.upper(): (pr.upper(), values[:7]) for code, (pr, values) in shfe_futures(f[1], d).items()}
    else:
        fut = {code: (p, normalize_bar(raw, NATIVE_FIELDS[venue], venue)[:7])
               for code, p, raw in outright(f[1], venue, d)}
    assert fut
    fid = _envelope(lane, tag, venue.upper(), f, dict(
        dataset="cn_daily", day=ds, contract_ids=sorted(exchange(p) + ":" + code for code, (p, _) in fut.items())))
    for code, (p, fields) in fut.items():
        _futbar(lane, (exchange(p), p, code, d, *fields, tag), fid, native_settle)
    if not _validated(dest / f"{venue}-options"):
        return lane
    oret = retained(dest / f"{venue}-options")
    options = {}
    if venue == "shfe":
        data, _sigma = shfe_options(oret[1], d)
        for code, (under, side, strike, values) in data.items():
            options[code] = (under[:-4].upper(), under, side, strike, values[:7], None, values[10])
    else:
        for code, p, under, side, strike, row in option_records(oret[1], venue, d):
            assert code not in options
            values = normalize_bar(row, NATIVE_FIELDS[venue], venue)
            delta = val(row["DELTA" if venue == "czce" else "delta"])
            iv = val(row["隐含波动率"]) if venue == "czce" else None
            options[code] = (p, under, side, strike, values[:7], iv, delta)
    oid = _envelope(lane, tag, venue.upper(), oret, dict(dataset="cn_option_bars", day=ds, contract_ids=sorted(options)))
    terms, ref = {}, None
    if venue == "czce":
        ref, rtag = retained(dest / "czce-option-reference"), "czce_official_option_reference"
        terms = {n.findtext("CtrCd"): {v.tag: v.text for v in n} for n in ET.parse(ref[1]).getroot()}
    elif venue == "shfe" and _validated(root / "shfe-masters" / ds):
        ref, rtag = retained(root / "shfe-masters" / ds), "shfe_option_parameter_report"
        terms = {t["INSTRUMENTID"]: t for t in read(ref[1])["OptionContractBaseInfo"]}
    if ref:
        assert set(terms) == set(options)
        tid = _envelope(lane, rtag, venue.upper(), ref, dict(
            dataset="cn_option_contract_snapshots", day=ds,
            contract_ids=sorted(exchange(v[0]) + ":" + code for code, v in options.items())))
    for code, (p, under, side, k, values, iv, delta) in options.items():
        v = exchange(p)
        assert fut[under.upper()][0] == p
        expiry = proof = None
        if ref:
            t = terms[code]
            if venue == "czce":
                assert t["PrdCd"] == p and Decimal(t["StrikePx"].replace(",", "")) == k
                assert t["CallPutTp"] == {"C": "看涨", "P": "看跌"}[side]
                expiry, listed, final = map(date.fromisoformat, (t["ExpiryDt"], t["FrstTrdDt"], t["LstTrdDt"]))
                qty = val(t["TckVal"].removesuffix("元")) / val(t["TckSz"].removesuffix("元/吨"))
                asset = "CN:CZCE:" + p
            else:
                assert t["COMMODITYID"].upper() == p and t["TRADINGDAY"] == stamp and t["EXCHANGEID"] in (v, "SHFE")
                listed, expiry = map(date.fromisoformat, (t["OPENDATE"], t["EXPIREDATE"]))
                final, qty, asset = expiry, Decimal(str(t["TRADEUNIT"])), canonical[p]
            assert listed <= d <= final <= expiry and qty == int(qty) > 0
            proof = rtag, d, tid, None, None, "same_session"
            lane.add("cn", "option_contract_snapshots", (
                v, code, code, asset, d, expiry, final, None, None, side, k, int(qty), None, None, None, None, None,
                None, None, rtag, tid, ref[2]["raw_sha256"], ref[2]["received_at"], None, None,
                json.dumps(t, ensure_ascii=False), "source_receipt_linked"))
        elif code in master:
            prod, month, right, k0, listing, end, rd, stag, rid = master[code]
            assert (prod, right, k0) == (p, side, k) and under.upper() == prod + month
            if listing <= d <= rd <= end:
                expiry = end
                proof = stag, rd, rid, None, None, "same_session" if d == rd else "reported_contract_lifecycle"
        elif (v, code) in proven and proven[v, code][0] == d and proven[v, code][1][1] < d:
            expiry, old = proven[v, code]
            proof = old[0], old[1], old[2], None, None, "reported_expiry_boundary"
        op, hi, lo, close, settle, vol, oi = values
        _option(lane, (tag, code, under, expiry, k, side, d, op, hi, lo, close, vol, None, v, p, oi, settle, iv,
                       delta), oid, proof, native_settle)
    return lane


INCOMPLETE_BODY = ("transport_incomplete", "uncertain_preserved")


def dictionary_prefix(folder, session, scope):
    """Contracts and section order decoded from a retained, transport-incomplete GFEX dictionary.

    Only whole JSON objects followed by a delimiter are kept; a product section is complete
    when a later section follows it.
    """
    folder = Path(folder)
    result = read(folder / "result.json")
    raw = Path(result["raw_path"])
    assert result["state"] in ("uncertain_preserved", "transport_incomplete") and result["http_status"] == 200
    assert result["raw_sha256"] == lake.digest(raw) and result["raw_bytes"] == raw.stat().st_size
    assert result["parameters"] == {"variety": scope, "trade_type": "1"}
    # Fetched after the close: the Shanghai day is the session or later (terms are immutable;
    # callers check the contracts against the dated option report).
    assert datetime.fromisoformat(result["received_at"]).astimezone(SHANGHAI).date() >= session
    if (folder / "headers").exists():
        lines = (folder / "headers").read_text().splitlines()
        headers = Parser().parsestr("\n".join(lines[1:]))
        assert parsedate_to_datetime(headers["Date"]).astimezone(SHANGHAI).date() >= session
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
    return rows, sections


def section_expiries(lane, root, session):
    """Attach expiries from complete product sections of an incomplete whole dictionary.

    Applies when ``gfex-terms`` was cut off in transfer and a product's own dictionary
    request was also incomplete: that product's section of the whole dictionary counts as
    complete only when a later section follows it, it must agree with every complete
    per-product dictionary and with the product's own partial dictionary, and its contracts
    must be exactly the product's contracts in the dated GFEX option report. Only bars with
    no verified expiry change; their terms, evidence and settlements belong to the separate
    ``gfex-dictionary-sections`` lane. Returns ``{product: contracts}`` for attached products.
    """
    session = date.fromisoformat(str(session))
    root = Path(root)
    whole, fallback = root / "gfex-terms", root / "gfex-product-terms"
    if not (fallback / "status.json").is_file() or _validated(whole) or not (whole / "result.json").is_file():
        return {}
    first = read(whole / "result.json")
    if first.get("http_status") != 200 or first["state"] != "uncertain_preserved":
        return {}
    outcomes = read(fallback / "status.json")["outcomes"]
    # An HTTP 200 body cut off in transfer: "transport_incomplete" (earlier runs) or "uncertain_preserved".
    incomplete = sorted(p for p, state in outcomes.items() if state in INCOMPLETE_BODY)
    if not incomplete:
        return {}
    rows, sections = dictionary_prefix(whole, session, "")
    for product in sections:
        if product in incomplete:
            continue
        other = read(fallback / product / "result.json")
        assert other["state"] == "downloaded_validated" and other["report_day"] >= str(session)
        these = Path(other["raw_path"])
        assert lake.digest(these) == other["raw_sha256"]
        complete = {v["contractId"]: v for v in read(these)["data"]}
        overlap = {c: v for c, v in rows.items() if v["varietyOrder"] == product}
        assert all(complete.get(c) == v for c, v in overlap.items())
        if product in sections[:-1]:
            assert set(complete) == set(overlap)
    _note, daily_raw, _info = retained(root / "gfex" / str(session) / "gfex-options")
    daily = read(daily_raw)["data"]
    attached = {}
    for product in incomplete:
        if product not in sections[:-1]:
            continue
        terms = {c: v for c, v in rows.items() if v["varietyOrder"] == product}
        own, _ = dictionary_prefix(fallback / product, session, product)
        assert own and set(own) <= terms.keys() and all(v == terms[c] for c, v in own.items())
        native = {v["delivMonth"]: v for v in daily if v["varietyOrder"] == product and v["delivMonth"]}
        assert set(native) == set(terms)
        attached[product] = terms
    if not attached:
        return {}
    bars = lane.rows["cn", "option_bars"]
    filled = 0
    for product, terms in attached.items():
        native = {v["delivMonth"]: v for v in daily if v["varietyOrder"] == product}
        open_bars = [i for i, b in enumerate(bars)
                     if b[13] == "GFEX" and b[14] == product.upper() and b[6] == session and b[3] is None]
        assert {bars[i][1] for i in open_bars} == set(terms)
        for i in open_bars:
            bar = bars[i]
            code, under, k, cp, settle = bar[1], bar[2], bar[4], bar[5], bar[16]
            v = terms[code]
            match = re.fullmatch(r"([a-z]+\d{4})-([CP])-(\d+(?:\.\d+)?)", code)
            start, expiry = map(date.fromisoformat, (v["startTradeDate"], v["endTradeDate"]))
            assert match and (match[1], match[2], Decimal(match[3])) == (under, cp, Decimal(str(k)))
            assert start <= session <= expiry
            assert Decimal(str(settle)) == Decimal(str(native[code]["clearPrice"]))
            assert int(v["unit"]) == v["unit"] and settle > 0
            bars[i] = (*bar[:3], expiry, *bar[4:])
            filled += 1
        lane.notes[f"{product.upper()} expiries confirmed in complete dated product section"] = len(terms)
    lane.notes[UNVERIFIED_NOTE] -= filled
    return {p: sorted(t) for p, t in attached.items()}


def stage_venue(home, root, session, release, venue):
    """Collect one venue's typed rows for ``session`` into a ``Lane`` named after the venue.

    For GFEX, also attaches expiries proven by complete sections of an incomplete dictionary
    (``section_expiries``). The caller writes it with ``lane.write(home)``.
    """
    if venue not in VENUES:
        raise ValueError(f"Unknown mainland exchange {venue!r}")
    lane = Lane(root, venue, release)
    fill(lane, root, session, venue, parent_context(home, release, session, venue))
    if venue == "gfex":
        section_expiries(lane, root, session)
    return lane


# ---------------------------------------------------------------- GFEX dictionary acquisition


def _gfex_report_day(doc):
    return datetime.fromtimestamp(doc["time"] / 1000, SHANGHAI).date()


def validate_gfex_terms(body, session, parameters, today):
    """Return (report_day, rows) for a complete dictionary report issued on/after the session."""
    doc = json.loads(body)
    assert str(doc["code"]) == "0" and doc["param"] == {k: [v] for k, v in parameters.items()}
    report_day = _gfex_report_day(doc)
    assert session <= report_day <= today
    data = doc["data"]
    assert data and len({r["contractId"] for r in data}) == len(data)
    assert all(r["tradeType"].strip() == "1" and r["startTradeDate"] <= r["endTradeDate"]
               and r["unit"] > 0 and r["tick"] > 0 for r in data)
    if parameters["variety"]:
        assert all(r["varietyOrder"] == parameters["variety"] for r in data)
    else:
        assert len(data) > 100
    return report_day, len(data)


def _published_terms(home, release, session):
    with lake.connect_store(home, "cn", backend="parquet", release=release) as db:
        db.execute("SET threads=1")
        return db.execute("""SELECT count(*) FROM source_receipts WHERE endpoint=? AND datasource_tag=?
            AND json_extract_string(native_parameters,'$.day')=?""",
                          [GFEX_TERMS, GFEX_TERMS_TAG, str(session)]).fetchone()[0] > 0


def _request_terms(client, dest, parameters, session, today):
    """One retained dictionary request; never called for an existing folder."""
    dest.mkdir(parents=True)
    request = dict(endpoint=GFEX_TERMS, parameters=parameters, requested_utc=now(), as_of=str(session), retries=0)
    save(dest / "request.json", request)
    record = dict(request, state="uncertain_preserved")
    raw = dest / "response.dat"
    try:
        with client.post(GFEX_TERMS, data=parameters, stream=True, timeout=(9, 300), allow_redirects=False,
                         headers={"Referer": GFEX_TERMS_REFERER, "User-Agent": "Mozilla/5.0"}) as reply:
            record["http_status"] = reply.status_code
            with raw.open("xb") as handle:
                for block in reply.iter_content(65536):
                    handle.write(block)
                    if handle.tell() > GFEX_TERMS_MAX_BYTES:
                        raise ValueError("GFEX dictionary exceeds its size bound")
        if record["http_status"] == 200:
            report_day, rows = validate_gfex_terms(raw.read_bytes(), session, parameters, today)
            record.update(state="downloaded_validated", report_day=str(report_day), rows=rows)
        else:
            record["state"] = "held_http"
    except (requests.RequestException, OSError, ValueError, AssertionError, KeyError, TypeError) as error:
        record["error_type"] = type(error).__name__
    if raw.exists():
        record.update(raw_path=str(raw), raw_bytes=raw.stat().st_size, raw_sha256=lake.digest(raw))
    record["received_at"] = now()
    save(dest / "result.json", record)
    return record


def acquire_gfex_terms(home, root, session, release, *, client=None, clock=None):
    """Retain the GFEX option contract dictionary for ``session`` (network; never replays).

    Requests the whole dictionary once into ``gfex-terms``. If that response was HTTP 200 but
    its transfer failed (the body is incomplete), requests each product listed in the dated
    GFEX option report once into ``gfex-product-terms/<product>`` and records
    ``gfex-product-terms/status.json``. A folder that already exists, or a receipt the parent
    release already holds for this endpoint and session, is never reissued.
    """
    session = date.fromisoformat(str(session))
    home, root = Path(home), Path(root)
    today = (clock or datetime.now(SHANGHAI)).astimezone(SHANGHAI).date()
    whole, fallback = root / "gfex-terms", root / "gfex-product-terms"
    with ExitStack() as stack:
        stack.enter_context(locked(home / "var" / "maintenance" / "gfex-daily-acquisition.lock"))
        if client is None:
            client = stack.enter_context(requests.Session())
            client.trust_env = False
        if not whole.exists():
            if _published_terms(home, release, session):
                return dict(state="protected", reason="published_receipt")
            _request_terms(client, whole, {"variety": "", "trade_type": "1"}, session, today)
        first = read(whole / "result.json") if (whole / "result.json").is_file() else {}
        if first.get("state") == "downloaded_validated":
            return dict(state="downloaded_validated", sources=[str(whole)])
        if not (first.get("http_status") == 200 and first.get("error_type")):
            return dict(state="held", whole=first.get("state", "existing_request_pending"))
        status_path = fallback / "status.json"
        if status_path.is_file() and not read(status_path)["unissued"]:
            return read(status_path)
        _note, daily_raw, _r = retained(root / "gfex" / str(session) / "gfex-options")
        products = sorted({r["varietyOrder"] for r in read(daily_raw)["data"] if r["delivMonth"]})
        outcomes = {}
        for product in products:
            dest = fallback / product
            if (dest / "result.json").is_file():
                result = read(dest / "result.json")
            elif dest.exists():
                result = dict(state="existing_request_pending")
            else:
                result = _request_terms(client, dest, {"variety": product, "trade_type": "1"}, session, today)
            outcomes[product] = result["state"]
            incomplete_body = result.get("http_status") == 200 and result.get("error_type")
            if result["state"] != "downloaded_validated" and not incomplete_body:
                break
        status = dict(session=str(session), original_attempt=str(whole / "result.json"),
                      original_raw_sha256=first.get("raw_sha256"), outcomes=outcomes,
                      unissued=sorted(set(products) - outcomes.keys()), utc=now())
        save(status_path, status)
        return status
