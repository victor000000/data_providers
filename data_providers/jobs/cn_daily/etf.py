"""Mainland ETF options and ETF/index cash closes for one CN session (the "etf" family).

Registered series
-----------------
* SSE 510050/510300/510500/588000/588080: ``sse_native_iv_nearest30_delta50_pair_v1`` from the
  exchange-reported leg IVs of the dated SSE risk report.
* SZSE 159901/159915/159919/159922: ``szse_approx_bsm_greek_inferred_iv_nearest30_v1`` (diagnostic),
  inferred from rounded exchange Greeks of the dated SZSE risk workbook.
* Cash: BaoStock dated raw/qfq ETF closes and share volume, BaoStock SSE index closes, the
  BaoStock whole-market stock day, Eastmoney ETF/index closes, the Sina dated ETF history and the
  Sina neutral-factor forward-adjusted ETF closes.

Publication lag
---------------
Both exchanges publish the dated risk report after the close, sometimes hours later. A dated
request made too early can return an empty report; that receipt stays attached to its own key
and is never replayed. The lag is an explicit, recorded state machine (``publication_state``):

``early`` (dated request, ``screener-<venue>-risk``)
  -> empty: ``control`` (an *independent* dated report, ``<venue>-risk-publication-control``)
       -> positive: ``posted`` (the original endpoint again, under a NEW claim key that embeds
          the control's raw sha256, ``screener-<venue>-risk-posted``)
       -> empty: ``watch`` (hourly mutable latest-issue checks, one claim per hour bucket)
          -> a dated issue: ``issue`` lane ``<venue>-posted-issue-recovery-<edition sha256>``,
             where the edition hashes the native issue contents. A partial/empty dated issue
             stays attached to its own edition; only a distinct issue opens a new lane.
             SZSE additionally needs the dated JSON control and workbook requested under the
             issue's signal; ``szse-posted-primary-risk`` stages the primary-host workbook.

Every later request carries a different semantic key derived from the publication evidence that
justified it; no attempted key is ever reissued.

All ``derive_*`` functions are pure over retained receipts: they read the session folder
``root`` (read-only), write the stage into ``out`` (defaults to ``root``) and return a
``stage.Lane`` whose ``outputs`` dict holds the lane's status notes. Lane notes that serve as
receipts (``dated-source.json``, ``selection.json``, ``validated/result.json``,
``*-calculation.json``) are re-derived and, when a note with the same content already exists in
``root``, that retained note is referenced instead of written again.
"""
import json
import re
import shutil
import warnings
import zlib
from collections import Counter, defaultdict
from datetime import UTC, date, datetime, timedelta
from decimal import ROUND_HALF_UP, Decimal, InvalidOperation
from hashlib import sha256
from io import BytesIO
from math import exp, isclose, pi
from pathlib import Path
from statistics import NormalDist
from urllib.parse import urlencode
from xml.etree import ElementTree as ET
from zipfile import ZipFile

from data_providers import lake, provenance
from data_providers.data import symbols
from data_providers.providers import cn_etf, szse_contracts
from data_providers.providers.cn_sse_option_risk import JSON_QUERY, parse_export, parse_json_report
from data_providers.providers.cn_sse_option_risk import JSON_SOURCE as SSE_JSON
from data_providers.providers.cn_sse_option_risk import SOURCE as SSE_EXPORT

from .run import now, read, save
from .stage import Lane

# --------------------------------------------------------------------------- registry

SSE_PRODUCTS = ("510050", "510300", "510500", "588000", "588080")
SZSE_PRODUCTS = ("159901", "159915", "159919", "159922")
PRODUCTS = {"sse": SSE_PRODUCTS, "szse": SZSE_PRODUCTS}
SSE_METHOD = "sse_native_iv_nearest30_delta50_pair_v1"
SZSE_METHOD = "szse_approx_bsm_greek_inferred_iv_nearest30_v1"
METHODS = {"sse": SSE_METHOD, "szse": SZSE_METHOD}
EXPECTED_SELECTIONS = {"sse": 5, "szse": 4}
SSE_TERMS = "sse_current_contract_report_v1"
SZSE_TERMS = szse_contracts.SOURCE
SZSE_XLSX = "szse_official_option_risk_xlsx"
SZSE_JSON = "szse_official_option_risk_json"
SINA_RISK = "sina_cn_etf_option_vendor_risk_v1"
SINA_QUOTES = "sina_cn_etf_option_reported_quote_v1"
EAST_OPTION_BARS = "eastmoney_cn_etf_option_close_snapshot_v1"
FLOW_METHOD = "exchange_reported_etf_option_right_totals_v1"
FLOW_SOURCES = {"SSE": "sse_official_etf_option_daily_totals", "SZSE": "szse_official_etf_option_daily_totals"}
FLOW_ENDPOINTS = {"SSE": "https://query.sse.com.cn/commonQuery.do",
                  "SZSE": "https://investor.szse.cn/api/report/ShowReport/data"}
FLOW_COLUMNS = {
    "SSE": ("SECURITY_CODE", "SECURITY_ABBR", "TOTAL_VOLUME", "CALL_VOLUME", "PUT_VOLUME",
            "LEAVES_QTY", "LEAVES_CALL_QTY", "LEAVES_PUT_QTY", "CP_RATE"),
    "SZSE": ("bddm", "bdmc", "cjl", "rccjl", "rpcjl", "wpchyzs", "wpcrchys", "wpcrphys", "rcrpccb"),
}
ETFS = tuple(f"CN:SSE:ETF:{c}" for c in SSE_PRODUCTS) + tuple(f"CN:SZSE:ETF:{c}" for c in SZSE_PRODUCTS)
# SSE index underlyings of the CFFEX index options, with the native names the sources print.
INDICES = {"000016": ("上证50", "HO"), "000300": ("沪深300", "IO"), "000852": ("中证1000", "MO")}
FORWARD_CONTROL = "CN:SSE:ETF:510050"
FORWARD_TARGETS = ("CN:SSE:ETF:588000", "CN:SZSE:ETF:159915")
FORWARD_TAG = "sina_etf_qfq_native_factor_v1"
FORWARD_METHOD = "sina_etf_native_qfq_neutral_interval_v1"

SSE_QUERY = "https://query.sse.com.cn/commonQuery.do"
SSE_EXPORT_URL = "https://query.sse.com.cn/derivative/downloadRisk.do"
SSE_DIRECTORY_QUERY = "SSE_ZQPZ_YSP_GGQQZSXT_XXPL_DRHY_SEARCH_L"
SZSE_REPORT = "https://www.szse.cn/api/report/ShowReport"
SZSE_MIRROR = "https://www.sse.org.cn/api/report/ShowReport"
REFERERS = {"sse": "https://www.sse.com.cn/assortment/options/risk/",
            "szse": "https://www.szse.cn/option/quotation/delay/risk/index.html"}
SINA_QUOTE_URL = "https://hq.sinajs.cn/list="
SINA_HISTORY_URL = "https://finance.sina.com.cn/realstock/company/{native}/hisdata_klc2/klc_kl.js"
BAOSTOCK_URL = "tcp://public-api.baostock.com:10030"
BAOSTOCK_FIELDS = "date,code,open,high,low,close,preclose,volume,amount,adjustflag,turn,tradestatus"
BAOSTOCK_STOCKS = "baostock_cn_stock_daily"
BAOSTOCK_STATUS = "baostock_cn_stock_daily_status"
BAOSTOCK_STATUS_METHOD = "baostock_native_tradestatus_raw"
EAST_INDEX = "eastmoney_index_daily"
EAST_INDEX_URL = "https://push2his.eastmoney.com/api/qt/stock/kline/get"
# Run-clock keys excluded when a re-derived note is compared with its retained original.
CLOCK_KEYS = frozenset({"utc", "checked_utc", "verified_utc"})
MAX_BYTES = 24_000_000
_SSE_CODE = re.compile(r"(\d{6})([CP])(\d{2})(\d{2})M(\d+)")


# --------------------------------------------------------------------------- shared helpers

def _day(value):
    return date.fromisoformat(str(value))


def _new_lane(out, name, release):
    lane = Lane(out, name, release)
    lane.outputs = {}
    return lane


def write(lane, home):
    """Save the lane's status notes, then its typed stage."""
    lane.folder.mkdir(parents=True, exist_ok=True)
    for relative, obj in getattr(lane, "outputs", {}).items():
        target = lane.folder / relative
        target.parent.mkdir(parents=True, exist_ok=True)
        save(target, obj)
    return lane.write(home)


def _strip(obj):
    return {k: v for k, v in obj.items() if k not in CLOCK_KEYS} if isinstance(obj, dict) else obj


def note(lane, root, relative, obj):
    """Return the path of an evidence note: the retained one in ``root`` if identical, else a new one."""
    retained = Path(root) / lane.name / relative
    if retained.is_file():
        if _strip(read(retained)) != _strip(json.loads(json.dumps(obj, default=str))):
            raise ValueError(f"Retained note {retained} differs from the re-derived evidence")
        return retained
    target = lane.folder / relative
    target.parent.mkdir(parents=True, exist_ok=True)
    save(target, obj)
    return target


def _link(lane, root, relative, source):
    """Keep a byte-identical copy of retained evidence inside the lane (hard link when possible)."""
    retained = Path(root) / lane.name / relative
    if retained.is_file():
        assert lake.digest(retained) == lake.digest(source)
        return retained
    target = lane.folder / relative
    target.parent.mkdir(parents=True, exist_ok=True)
    if not target.exists():
        try:
            target.hardlink_to(source)
        except OSError:
            shutil.copyfile(source, target)
    assert lake.digest(target) == lake.digest(source)
    return target


def _source(lane, store, tag, provider, path, raw, endpoint, clock, params):
    return lane.receipt(store, datasource_tag=tag, provider=provider, receipt_path=path, raw_path=raw,
                        endpoint=endpoint, received_at=clock, parameters=params)["receipt_id"]


def _receipt_row(lane, store, envelope):
    lane.add(store, "source_receipts", envelope.values())
    return envelope["receipt_id"]


def _original(path):
    """Read a retained HTTP receipt and verify its raw bytes; return (record, raw path)."""
    record = read(path)
    body = Path(record["raw_path"])
    assert record["http_status"] == 200 and lake.digest(body) == record["raw_sha256"]
    assert body.stat().st_size == record["raw_bytes"]
    return record, body


def _stage_artifact(root, lane, table):
    """Path of a verified artifact of an earlier stage in the same session, or None."""
    manifest = Path(root) / lane / "normalized" / "stage.json"
    if not manifest.is_file():
        return None
    item = read(manifest)["artifacts"].get(table)
    if not item:
        return None
    assert lake.digest(Path(item["path"])) == item["sha256"]
    return item["path"]


def _required_artifact(root, lane, table):
    path = _stage_artifact(root, lane, table)
    if path is None:
        raise FileNotFoundError(f"{lane} has no staged {table}")
    return path


def calendar(snap, session, *, before=45, after=400):
    """Open CN sessions in a window around ``session`` from the parent release calendar."""
    session = _day(session)
    with lake.configured_connection() as db:
        return [d for d, in db.execute(
            "SELECT DISTINCT day FROM (" + snap.query("reference", "calendar") + ") WHERE venue='CN' AND is_open "
            "AND day BETWEEN ? AND ? ORDER BY 1",
            [session - timedelta(days=before), session + timedelta(days=after)]).fetchall()]


def previous_session(snap, session):
    with lake.configured_connection() as db:
        value, = db.execute("SELECT max(day) FROM (" + snap.query("reference", "calendar") + ") "
                            "WHERE venue='CN' AND is_open AND day<?", [_day(session)]).fetchone()
    if value is None:
        raise ValueError(f"No CN session precedes {session}")
    return value


def semantic_key(endpoint, parameters):
    """Claim key shared with the earlier dated-risk acquisitions."""
    return sha256(json.dumps(dict(endpoint=endpoint, parameters=parameters), sort_keys=True,
                             separators=(",", ":")).encode()).hexdigest()


def posted_key(endpoint, parameters, signal_sha256):
    """A posted re-request is a new semantic request: it names the publication evidence."""
    return semantic_key(endpoint, dict(endpoint=endpoint, parameters=parameters,
                                       publication_signal_sha256=signal_sha256))


def issue_key(endpoint, parameters, method="GET"):
    """Key of one mutable latest-issue observation (scoped by an hourly claim directory)."""
    return sha256(json.dumps([method, endpoint, parameters], sort_keys=True).encode()).hexdigest()


# --------------------------------------------------------------------------- SSE selection

def scheduled(code):
    """Standard SSE expiry: the fourth Wednesday of the contract month."""
    match = _SSE_CODE.fullmatch(code)
    if not match:
        return None
    first = date(2000 + int(match[3]), int(match[4]), 1)
    return first + timedelta(days=(2 - first.weekday()) % 7 + 21)


def sse_select(native, session, expiries, products=SSE_PRODUCTS):
    """Nearest-30-day expiry, call/put pair closest to |delta| 0.5; mean of native leg IVs."""
    grouped = defaultdict(dict)
    for row in native:
        code = row["CONTRACT_ID"]
        match = _SSE_CODE.fullmatch(code)
        if not match:
            continue
        product, right, _, _, strike = match.groups()
        expiry = next((candidate for candidate in expiries if candidate >= scheduled(code)), None)
        if expiry is None:
            assert (scheduled(code) - session).days > 90
            continue
        iv, delta = map(Decimal, (row["IMPLC_VOLATLTY"], row["DELTA_VALUE"]))
        tenor = (expiry - session).days
        if 7 <= tenor <= 90 and 0 < iv <= 5 and delta.is_finite():
            values = grouped[product, expiry, int(strike)]
            assert right not in values
            values[right] = (iv, delta, code, row["SECURITY_ID"])
    ranks = defaultdict(list)
    for (product, expiry, strike), legs in grouped.items():
        if set(legs) != {"C", "P"}:
            continue
        a, b = legs["C"], legs["P"]
        tenor_deviation = abs((expiry - session).days - 30)
        original_delta_error = abs(float(a[1]) - .5) + abs(float(b[1]) + .5)
        independent_delta_error = abs(a[1] - Decimal(".5")) + abs(b[1] + Decimal(".5"))
        ranks[product].append((tenor_deviation, original_delta_error, expiry, strike, a, b, independent_delta_error))
    assert sorted(ranks) == sorted(products), (sorted(ranks), products)
    decisions = []
    for product, rows in sorted(ranks.items()):
        best = min(rows)
        chosen = min(rows, key=lambda item: (item[0], item[6], item[2], item[3]))
        assert chosen[2:6] == best[2:6], (product, best, chosen)
        tenor_gap, _, expiry, strike, call, put, delta_error = best
        value = float((call[0] + put[0]) / 2)
        assert abs(value - (float(call[0]) + float(put[0])) / 2) < 1e-15
        decisions.append(dict(product=product, day=str(session), expiry=str(expiry), strike=strike / 1000,
                              native_ivs=[str(call[0]), str(put[0])], contracts=[call[2], put[2]],
                              security_ids=[call[3], put[3]], iv=value, days_from_target=tenor_gap,
                              delta_error=str(delta_error), eligible_pairs=len(rows)))
    return decisions


# --------------------------------------------------------------------------- SZSE selection

_NORMAL = NormalDist()


def infer(delta, gamma, vega, call):
    """Zero-dividend BSM Greek inversion with a rounded-input interval; not native IV."""
    p = delta + (not call)
    if not (.2 < p < .8 and gamma > .0005 and vega > .0005):
        return None

    def phi2(a):
        return _NORMAL.pdf(_NORMAL.inv_cdf(a)) ** 2
    lo_p, hi_p = p - .0005, p + .0005
    pvals = [phi2(lo_p), phi2(hi_p)]
    if lo_p <= .5 <= hi_p:
        pvals.append(phi2(.5))
    iv = phi2(p) / (gamma * vega)
    lo = min(pvals) / ((gamma + .0005) * (vega + .0005))
    hi = max(pvals) / ((gamma - .0005) * (vega - .0005))
    if not 0 < lo <= iv <= hi <= 5 or (hi - lo) / iv > .02:
        return None
    return iv, lo, hi


def szse_eligibles(rows, expiries, session, products=SZSE_PRODUCTS):
    """Nearest-30-day pair by |delta| 0.5 with Greek-inferred leg IVs (diagnostic method)."""
    pattern = re.compile(r"(" + "|".join(products) + r")([CP])(\d{2})(\d{2})M(\d+)")
    groups = defaultdict(dict)
    for product, contract, code, name, d, t, g, v, r in rows:
        match = pattern.fullmatch(code)
        if not match:
            continue
        assert product == match[1]
        right = match[2]
        start = date(2000 + int(match[3]), int(match[4]), 1)
        target = start + timedelta(days=(2 - start.weekday()) % 7 + 21)
        expiry = next((x for x in expiries if x >= target), None)
        if expiry is None or not 7 <= (expiry - session).days <= 90:
            continue
        point = infer(float(d), float(g), float(v), right == "C")
        if point:
            key = (product, expiry, int(match[5]))
            assert right not in groups[key]
            groups[key][right] = (contract, code, d, g, v, point)
    results = defaultdict(list)
    for (product, expiry, strike), legs in groups.items():
        if set(legs) != {"C", "P"}:
            continue
        c, p = legs["C"], legs["P"]
        score = (abs((expiry - session).days - 30), abs(float(c[2]) - .5) + abs(float(p[2]) + .5), expiry, strike)
        results[product].append((score, legs))
    assert sorted(results) == sorted(products), (sorted(results), products)
    choices = []
    for product, options in sorted(results.items()):
        score, pair = min(options, key=lambda x: x[0])
        _, _, expiry, strike = score
        for right, (contract, code, delta, gamma, vega, iv) in pair.items():
            z = _NORMAL.inv_cdf(float(delta) + (right == "P"))
            control = exp(-z * z) / (2 * pi * float(gamma) * float(vega))
            assert isclose(control, iv[0], rel_tol=1e-14)
            assert 0 < iv[1] <= control <= iv[2] and (iv[2] - iv[1]) / control <= .02
        iv, low, high = [sum(leg[-1][i] for leg in pair.values()) / 2 for i in range(3)]
        choices.append(dict(product=product, day=str(session), expiry=str(expiry), strike=strike / 1000,
                            iv=iv, rounding_iv_low=low, rounding_iv_high=high, eligible_pairs=len(options),
                            legs={side: dict(contract=leg[0], code=leg[1], delta=str(leg[2]), gamma=str(leg[3]),
                                             vega=str(leg[4]), interval=leg[5]) for side, leg in pair.items()}))
    return choices


# --------------------------------------------------------------------------- SZSE report parsing

SZSE_HEADERS = ("序号", "合约编码", "合约代码", "合约简称", "Delta", "Theta", "Gamma", "Vega", "Rho")
SZSE_FIELDS = ("rowid", "hybm", "hydm", "hyjc", "delta", "theta", "gamma", "vega", "rho")
_XLSX_NS = "{http://schemas.openxmlformats.org/spreadsheetml/2006/main}"


def xlsx_rows(body):
    from openpyxl import load_workbook
    with warnings.catch_warnings():
        warnings.filterwarnings("ignore", message="Workbook contains no default style")
        workbook = load_workbook(BytesIO(body), read_only=True, data_only=True)
    try:
        assert workbook.sheetnames == ["合约风险指标"]
        sheet = workbook.active
        sheet.reset_dimensions()
        rows = iter(sheet.values)
        assert next(rows) == SZSE_HEADERS
        return list(rows)
    finally:
        workbook.close()


def xml_rows(body):
    with ZipFile(BytesIO(body)) as archive:
        sheet = ET.fromstring(archive.read("xl/worksheets/sheet1.xml"))
    rows = []
    for row in sheet.find(f"{_XLSX_NS}sheetData"):
        number = row.attrib["r"]
        assert [cell.attrib["r"] for cell in row] == [f"{column}{number}" for column in "ABCDEFGHI"]
        rows.append(tuple(cell.find(f"{_XLSX_NS}is/{_XLSX_NS}t").text for cell in row))
    assert rows[0] == SZSE_HEADERS
    return rows[1:]


def workbook_rows(body):
    """The dated workbook through two independent readers, which must agree."""
    rows = xlsx_rows(body)
    assert rows == xml_rows(body)
    return rows


def json_rows(body, day, page):
    result, = json.loads(body)
    meta = result["metadata"]
    assert (meta["subname"], meta["catalogid"], meta["pageno"]) == (day, "option_hyfxzb", page)
    assert meta["conditions"][0]["defaultValue"] == day
    return [tuple(item[field] for field in SZSE_FIELDS) for item in result["data"]], meta


def native_fields(row):
    _, contract, code, name, *metrics = row
    assert re.fullmatch(r"[0-9]{8}", contract) and re.fullmatch(r"[0-9]{6}[CP][0-9]{4}[A-Z][0-9]{6}[A-Z]*", code), row
    assert name and all(re.fullmatch(r"-?[0-9]+\.[0-9]{3}", value) for value in metrics), row
    return (code[:6], contract, code, name, *(Decimal(value) for value in metrics))


# --------------------------------------------------------------------------- contract terms

def _latest_terms(snap, venue, source, session, columns):
    with lake.configured_connection() as db:
        return db.execute(
            f"SELECT {columns} FROM (" + snap.query("cn", "option_contract_snapshots") + ") WHERE venue=? AND source=? "
            "AND report_date<=? QUALIFY row_number() OVER (PARTITION BY exchange_contract_id "
            "ORDER BY report_date DESC)=1", [venue, source, _day(session)]).fetchall()


def _previous_directory_lanes(root):
    return sorted(p.parents[1].name for p in Path(root).glob("sse-*-contract-directory/normalized/stage.json"))


def sse_directory_lane(reported):
    """Established lane name of an SSE directory printed with the previous session's date."""
    return f"sse-{_day(reported):%b%d}-contract-directory".lower()


def sse_contract_rows(raw, receipt, received, reported):
    """Normalize the SSE current contract directory printed for ``reported``."""
    body = read(raw)
    assert not (body["actionErrors"] or body["fieldErrors"])
    assert body["sqlId"] == SSE_DIRECTORY_QUERY
    rows, native_prices, counts = [], {}, Counter()
    for record in body["result"]:
        assert record["TIMESAVE"] == reported.isoformat() and record["UNDERLYING_TYPE"] == "EBS"
        symbol = re.search(r"\((\d{6})\)$", record["SECURITYNAMEBYID"])[1]
        instrument = f"CN:SSE:{symbol}"
        assert symbols.for_source(instrument, "sse") == symbol
        contract = record["SECURITY_ID"]
        trading_code = record["CONTRACT_ID"]
        assert re.fullmatch(r"[0-9]{8}", contract) and re.fullmatch(symbol + r"[CP][0-9]{4}[A-Z][0-9]{5}", trading_code)
        expiry, exercise, delivery = (datetime.strptime(record[k], "%Y%m%d").date()
                                      for k in ("EXPIRE_DATE", "EXERCISE_DATE", "DELIVERY_DATE"))
        start = datetime.strptime(record["START_DATE"], "%Y%m%d").date()
        assert start <= reported <= expiry and exercise == expiry <= delivery
        right = {"认购": "C", "认沽": "P"}[record["CALL_OR_PUT"]]
        assert right == trading_code[6] and record["OPTION_TYPE"] == "E"
        strike, multiplier = Decimal(record["EXERCISE_PRICE"]), int(record["CONTRACT_UNIT"])
        prior = Decimal(record["SETTL_PRICE"])
        assert strike > 0 and multiplier > 0 and prior >= 0
        native_prices.setdefault(symbol, set()).add(record["UNDERLYING_CLOSEPX"])
        counts[symbol] += 1
        rows.append(("SSE", contract, trading_code, instrument, reported, expiry, None, exercise, delivery,
                     right, strike, multiplier, None, None, None, record["CHANGEFLAG"], prior, None, None,
                     SSE_TERMS, receipt["receipt_id"], receipt["raw_sha256"], received, None, None,
                     json.dumps(record, sort_keys=True, ensure_ascii=False), "raw_checksum_verified"))
    assert all(len(values) == 1 for values in native_prices.values())
    return rows, counts, {code: next(iter(values)) for code, values in native_prices.items()}


def directory_report_date(original):
    """The session an SSE current-directory response prints (it may lag the request)."""
    _, raw = _original(original)
    reported = {r["TIMESAVE"] for r in read(raw)["result"]}
    assert len(reported) == 1
    return _day(next(iter(reported)))


def derive_sse_previous_directory(home, root, session, release, original, *, out=None):
    """``sse-<prev>-contract-directory``: an SSE directory fetched after the close that still
    prints the previous session. It is stored on the date the exchange printed."""
    snap = lake.Release(home, release)
    note_path = Path(original)
    record, raw = _original(note_path)
    reported = directory_report_date(note_path)
    expected = previous_session(snap, session)
    if reported != expected:
        raise ValueError(f"SSE directory prints {reported}, not the previous session {expected}")
    lane = _new_lane(out or root, sse_directory_lane(reported), release)
    proof = provenance.receipt_envelope(
        datasource_tag=SSE_TERMS, provider="SSE", receipt_path=note_path, raw_path=raw, endpoint=record["endpoint"],
        received_at=record["received_at"], parameters=dict(source_parameters=record["parameters"],
                                                           reported_date=reported.isoformat()))
    _receipt_row(lane, "cn", proof)
    rows, counts, _ = sse_contract_rows(raw, proof, datetime.fromisoformat(record["received_at"]).replace(tzinfo=None),
                                        reported)
    assert len(rows) == len({v[1] for v in rows}) and set(counts) == set(SSE_PRODUCTS)
    for row in rows:
        lane.add("cn", "option_contract_snapshots", row)
    lane.outputs["outcomes.json"] = dict(native_report_date=reported.isoformat(), retrieved_utc=record["received_at"],
                                         original=str(note_path), rows=len(rows), by_product=dict(counts),
                                         receipt_id=proof["receipt_id"])
    return lane


def derive_szse_following_directory(home, root, session, release, *, out=None,
                                    name="szse-following-contract-directory",
                                    terms_lane="etf-contract-directories",
                                    totals_lane="etf-posted-contracts-and-volumes"):
    """Session previous settlements from the next issued SZSE contract directory (前结算价)."""
    import pandas as pd
    session = _day(session)
    snap = lake.Release(home, release)
    lane = _new_lane(out or root, name, release)
    request = read(Path(root) / name / "acquisition.json")
    report_day = _day(request["reported_directory_date"])
    stamp, control = _original(Path(request["source_signal"]))
    descriptor, original = _original(Path(request["workbook"]))
    report, = read(control)
    meta = report["metadata"]
    assert meta["catalogid"] == "option_drhy" and meta["subname"] == str(report_day)
    with warnings.catch_warnings():
        warnings.filterwarnings("ignore", message="Workbook contains no default style")
        records = pd.read_excel(original, dtype=str, keep_default_na=False).to_dict("records")
    assert len(records) == int(meta["recordcount"]) and {r["交易日期"] for r in records} == {str(report_day)}
    keys = {"hybm": "合约编码", "hydm": "合约代码", "hyjc": "合约简称", "bdzqdm": "标的证券简称(代码)",
            "hylx": "合约类型", "xqjg": "行权价", "hydw": "合约单位", "hzjyrq": "最后交易日", "xqrq": "行权日",
            "dqrq": "到期日", "jsrq": "交收日", "qjsjg": "前结算价", "ztjg": "涨停价格", "dtjg": "跌停价格",
            "gpbz": "新挂", "tzbz": "合约调整", "tpbz": "停牌"}
    assert len(report["data"]) == 20
    for i, row in enumerate(report["data"]):
        assert int(row["rowid"]) == i + 1 and all(row[k] == records[i][v] for k, v in keys.items())
    terms_file = _required_artifact(root, terms_lane, "cn.option_contract_snapshots")
    totals_file = _required_artifact(root, totals_lane, "cn.option_flow_daily")
    assert previous_session(snap, report_day) == session
    with lake.configured_connection() as db:
        terms = {r[0]: r[1:] for r in db.execute(
            "SELECT exchange_contract_id,contract_code,underlying,call_put,strike,expiry,multiplier,source_receipt "
            "FROM read_parquet(?) WHERE venue='SZSE' AND report_date=?", [terms_file, session]).fetchall()}
        totals = {}
        for fund, c, p in db.execute("SELECT underlying,call_oi,put_oi FROM read_parquet(?) WHERE source=? AND day=?",
                                     [totals_file, FLOW_SOURCES["SZSE"], session]).fetchall():
            totals[fund[-6:], "C"] = int(c)
            totals[fund[-6:], "P"] = int(p)
    received = datetime.fromisoformat(descriptor["received_at"]).astimezone(UTC).replace(tzinfo=None)
    receipt = provenance.receipt_envelope(
        datasource_tag=SZSE_TERMS, provider="SZSE", receipt_path=Path(request["workbook"]), raw_path=original,
        endpoint=descriptor["endpoint"], received_at=descriptor["received_at"],
        parameters=dict(dataset="cn_option_contract_snapshots", reported_day=str(report_day),
                        source_parameters=descriptor["parameters"], dated_control_sha256=stamp["raw_sha256"],
                        previous_exchange_session=str(session)))
    rid = _receipt_row(lane, "cn", receipt)
    native = szse_contracts.parse(records, receipt_path=rid, raw_sha256=descriptor["raw_sha256"], received_at=received)
    columns = [v["name"] for v in snap.table("cn", "option_contract_snapshots")["schema"]]
    ois, decisions = Counter(), {}
    for original_row, row in zip(records, native, strict=True):
        sec = row["exchange_contract_id"]
        assert sec == original_row["合约编码"] and row["report_date"] == report_day
        under = row["underlying"]
        fund = under.rsplit(":", 1)[-1]
        side = row["call_put"]
        oi = Decimal(original_row["合约总持仓"].replace(",", ""))
        assert oi == row["open_interest"] == int(oi) and oi >= 0
        ois[fund, side] += int(oi)
        evidence = terms.get(sec)
        matched = evidence and (row["contract_code"], under, side, row["strike"], row["expiry"],
                                row["multiplier"]) == evidence[:6]
        settlement = Decimal(original_row["前结算价"].replace(",", ""))
        assert settlement == Decimal(str(row["previous_settlement"]))
        if matched:
            row["previous_settlement_date"] = session
        if matched and settlement > 0:
            lane.add("cn", "option_prior_settlements", (SZSE_TERMS, "SZSE", fund, sec, session, report_day,
                                                        row["strike"], side, row["expiry"], settlement, "前结算价",
                                                        rid, evidence[-1], None))
        decisions[sec] = dict(matched_terms=bool(matched), session=str(session),
                              reported_previous_settlement=str(settlement), directory_open_interest=int(oi),
                              membership_receipt=evidence[-1] if matched else None)
        lane.add("cn", "option_contract_snapshots", [row[k] for k in columns])
    assert set(decisions) == set(terms) and len(totals) == 2 * len(SZSE_PRODUCTS) and ois == totals
    accepted = sum(v["matched_terms"] and Decimal(v["reported_previous_settlement"]) > 0 for v in decisions.values())
    lane.outputs["outcomes.json"] = dict(
        session=str(session), report_day=str(report_day), directory_contracts=len(native),
        accepted_previous_settlements=accepted, matched_contract_terms=sum(v["matched_terms"] for v in decisions.values()),
        directory_sha256=descriptor["raw_sha256"], dated_control_sha256=stamp["raw_sha256"],
        tested_json_rows=len(report["data"]), directory_receipt=rid, previous_membership_stage=terms_file,
        previous_membership_stage_sha256=lake.digest(Path(terms_file)), official_daily_totals=totals_file,
        official_daily_totals_sha256=lake.digest(Path(totals_file)),
        official_open_interest_by_fund_and_right={":".join(k): v for k, v in sorted(ois.items())},
        total_contract_open_interest=sum(ois.values()), outcomes=decisions, checked_utc=now())
    return lane


# --------------------------------------------------------------------------- publication-lag state

def _early(root, session, venue, posted=False):
    lane = f"screener-{venue}-risk" + ("-posted" if posted else "")
    return Path(root) / lane / str(_day(session)) / f"{venue}-risk"


def issue_edition(venue, body):
    """Content identity of one native latest issue: (edition sha256, dates, record count, rows)."""
    payload = json.loads(body)
    if venue == "sse":
        data = payload["result"]
        observed = {v["TRADE_DATE"] for v in data}
        quantity = len(data)
    else:
        record, = payload
        meta = record["metadata"]
        assert meta["catalogid"] == "option_hyfxzb" and not record.get("error")
        observed = {meta["subname"]} if meta["subname"] else set()
        quantity = int(meta["recordcount"])
        data = record["data"]
        assert quantity >= len(data)
    edition = sha256(json.dumps([sorted(observed), quantity, data], sort_keys=True,
                                ensure_ascii=False).encode()).hexdigest()
    return edition, observed, quantity, data


def issue_lane(venue, edition):
    return f"{venue}-posted-issue-recovery-{edition}"


def _staged_rows(root, lane, table="history.iv_observations_v2"):
    manifest = Path(root) / lane / "normalized" / "stage.json"
    if not manifest.is_file():
        return None
    return read(manifest)["artifacts"].get(table, {}).get("rows", 0)


def publication_state(root, session, venue):
    """Recorded publication-lag state of one venue's dated risk report for ``session``.

    Returns ``dict(state=..., evidence=..., next=...)``. ``next`` names the only admissible
    acquisition step; it never names a request whose key already has a lane, a claim or a receipt.
    """
    root, ds = Path(root), str(_day(session))
    selected = sum(_staged_rows(root, p.parents[1].name) or 0 for p in root.glob(
        f"{venue}-posted-issue-recovery-*/normalized/stage.json"))
    if venue == "szse":
        selected += _staged_rows(root, "szse-posted-primary-risk") or 0
    for lane in (f"screener-{venue}-risk", f"screener-{venue}-risk-posted"):
        validation = root / lane / "validation.json"
        if validation.is_file():
            selected += len(read(validation)["selected"].get(ds, []))
    if selected >= EXPECTED_SELECTIONS[venue]:
        return dict(state="registered_selections_staged", evidence=selected, next=None)
    early = _early(root, ds, venue) / "result.json"
    if not early.is_file():
        return dict(state="awaiting_early_request", evidence=None, next="acquire_dated_risk")
    first = read(early)
    if first["state"] == "downloaded_validated" or (
            first["state"] == "retained_workbook" and venue == "szse"
            and (early.parent / "date-control/result.json").is_file()
            and read(early.parent / "date-control/result.json")["state"] == "downloaded_validated"):
        return dict(state="early_report_validated", evidence=str(early), next=None)
    control = root / f"{venue}-risk-publication-control" / "status.json"
    if not (root / f"{venue}-risk-publication-control" / "result.json").is_file():
        return dict(state="early_report_empty", evidence=str(early), next="acquire_publication_control")
    if not control.is_file():
        return dict(state="control_retained_unstaged", evidence=str(control.parent / "result.json"),
                    next="derive_publication_control")
    info = read(control)
    if info.get("positive_publication"):
        posted = _early(root, ds, venue, posted=True) / "result.json"
        if not posted.is_file():
            return dict(state="control_positive", evidence=str(control), next="acquire_posted_report")
        return dict(state="posted_report_retained", evidence=str(posted), next="derive_dated_risk")
    issues = sorted(p.parents[1].name for p in root.glob(f"{venue}-posted-issue-recovery-*/outcomes.json"))
    if venue == "szse" and (root / "szse-posted-primary-risk" / "outcomes.json").is_file():
        issues.append("szse-posted-primary-risk")
    if issues:
        return dict(state="posted_issue_without_admissible_selection", evidence=issues, next="acquire_latest_issue")
    return dict(state="control_empty", evidence=str(control), next="acquire_latest_issue")


# --------------------------------------------------------------------------- dated (early/posted) risk

def _verified_expiries(native, terms, calendar_days, session):
    """Expiries of the referenced SSE contract months, confirmed by exchange terms or calendar."""
    pattern = re.compile(r"(\d{6})[CP](\d{2})(\d{2})M\d+")

    def schedule(match):
        start = date(2000 + int(match[2]), int(match[3]), 1)
        return start + timedelta(days=(2 - start.weekday()) % 7 + 21)
    month_expiries = {}
    for code, exp_ in terms.values():
        match = pattern.fullmatch(code or "")
        if not match or not exp_:
            continue
        month = schedule(match)
        if month <= exp_ and (exp_ - month).days <= 15:
            month_expiries.setdefault(month, set()).add(exp_)
    inferred = {t: next(iter(v)) for t, v in month_expiries.items() if len(v) == 1}
    referenced = {schedule(match) for x in native if (match := pattern.fullmatch(x["CONTRACT_ID"]))}
    verified = {}
    for target in referenced:
        exchange_day = next((d for d in calendar_days if d >= target), None)
        if exchange_day is not None and target in inferred:
            assert inferred[target] == exchange_day, (target, exchange_day, inferred[target])
        expiry = inferred.get(target, exchange_day)
        if expiry:
            verified[target] = expiry
    included, unresolved = [], []
    for x in native:
        match = pattern.fullmatch(x["CONTRACT_ID"])
        if not match:
            continue
        target = schedule(match)
        if target in verified:
            included.append(x)
        else:
            unresolved.append((match[1], target))
    return included, unresolved, sorted(set(verified.values()))


def _add_sse_dated(lane, snap, folder, session, held, selected):
    """Stage one validated dated SSE JSON risk report and its registered selections."""
    ds = str(session)
    path, raw = folder / "result.json", folder / "response.dat"
    received = read(path)
    assert received["day"] == ds and received["retries"] == 0
    claim = read(Path(received["semantic_claim"]))
    assert claim["request_path"] == str(folder / "request.json") and claim["semantic_key"] == received["semantic_key"]
    assert lake.digest(raw) == received["raw_sha256"] and received["http_status"] == 200
    original = read(raw)["result"]
    restored = parse_json_report(raw.read_bytes(), session, "qualification")
    fields = ("DELTA_VALUE", "THETA_VALUE", "GAMMA_VALUE", "VEGA_VALUE", "RHO_VALUE", "IMPLC_VOLATLTY")
    assert {r[2]: (*r[7:12], r[-1]) for r in restored} == {
        x["SECURITY_ID"]: tuple(Decimal(x[k]) for k in fields) for x in original}
    terms = {s: (c, e) for s, c, e in _latest_terms(snap, "SSE", SSE_TERMS, session,
                                                    "exchange_contract_id,contract_code,expiry")}
    days = calendar(snap, session)
    included, unresolved, expiries = _verified_expiries(original, terms, days, session)
    observations = sse_select(included, session, expiries)
    chosen = {x["product"]: abs((date.fromisoformat(x["expiry"]) - session).days - 30) for x in observations}
    # A deferred standard Wednesday can only increase this positive lower bound.
    assert all((w - session).days > 30 + chosen[p] for p, w in unresolved), (session, set(unresolved), chosen)
    decisions = []
    for x in observations:
        want = date.fromisoformat(x["expiry"])
        miss = [(s, c) for s, c in zip(x["security_ids"], x["contracts"]) if terms.get(s) != (c, want)]
        if miss:
            held.append(dict(product=x["product"], day=ds, missing_terms=miss, expected_expiry=x["expiry"]))
            continue
        decisions.append(x)
    selected[ds] = [x["product"] for x in decisions]
    native = provenance.receipt_envelope(datasource_tag=SSE_JSON, provider="SSE", receipt_path=path, raw_path=raw,
                                         endpoint=received["endpoint"], received_at=received["completed_utc"],
                                         parameters=received["parameters"])
    derived = lane.receipt("history", datasource_tag=SSE_METHOD, provider="SSE", receipt_path=path, raw_path=raw,
                           endpoint=received["endpoint"], received_at=received["completed_utc"],
                           parameters=dict(day=ds, method=SSE_METHOD, raw_risk_receipt=native["receipt_id"],
                                           selection=decisions))
    risk = parse_json_report(raw.read_bytes(), session, native["receipt_id"])
    assert len(risk) == received["native_rows"] == len(original)
    _receipt_row(lane, "cn", native)
    for row in risk:
        lane.add("cn", "option_risk_daily", row)
    clock = datetime.now(UTC).replace(tzinfo=None)
    for row in decisions:
        product, value = row["product"], row["iv"]
        expiry = date.fromisoformat(row["expiry"])
        lane.add("cn", "iv_history", (session, product, expiry, value, None, SSE_METHOD))
        lane.add("history", "iv_observations_v2", (
            f"CN:SSE:{product}", product, "CN", "SSE", session, SSE_METHOD, SSE_METHOD, SSE_METHOD, value, None,
            (expiry - session).days, expiry, None, None, None, derived["receipt_id"], derived["raw_sha256"], clock,
            "native_raw_checksum_verified_derived_daily_iv", "cross_source_inconsistent", "not_compared"))


def _add_szse_dated(lane, snap, folder, session, held, selected):
    """Stage one dated SZSE workbook (with its matching dated JSON control) and selections."""
    ds = str(session)
    request, report, raw = (folder / n for n in ("request.json", "result.json", "response.dat"))
    result = read(report)
    assert result["parameters"] == read(request)["parameters"] and result["retries"] == 0
    assert result["state"] == "retained_workbook" and lake.digest(raw) == result["raw_sha256"]
    parsed = workbook_rows(raw.read_bytes())
    assert parsed and [int(r[0]) for r in parsed] == list(range(1, len(parsed) + 1))
    dated = folder / "date-control"
    checked = read(dated / "result.json")
    assert checked["state"] == "downloaded_validated" and checked["recordcount"] == len(parsed)
    assert lake.digest(dated / "response.dat") == checked["raw_sha256"] and checked["workbook_sha256"] == result["raw_sha256"]
    top, _ = json_rows((dated / "response.dat").read_bytes(), ds, 1)
    assert top == parsed[:len(top)] and len(top) == checked["rows"]
    normalized = [native_fields(row) for row in parsed]
    assert len({r[1] for r in normalized}) == len({r[2] for r in normalized}) == len(parsed)
    days = [d for d in calendar(snap, session) if d >= session]
    terms = {s: (c, e) for s, c, e in _latest_terms(snap, "SZSE", SZSE_TERMS, session,
                                                    "exchange_contract_id,contract_code,expiry")}
    selected_rows = []
    for x in szse_eligibles(normalized, days, session):
        want = date.fromisoformat(x["expiry"])
        miss = [(r["contract"], r["code"]) for r in x["legs"].values() if terms.get(r["contract"]) != (r["code"], want)]
        if miss:
            held.append(dict(product=x["product"], day=ds, missing_terms=miss, expected_expiry=x["expiry"]))
            continue
        selected_rows.append(x)
    selected[ds] = [x["product"] for x in selected_rows]
    received = result["completed"]
    params = dict(result["parameters"], date_control_result_sha256=lake.digest(dated / "result.json"),
                  date_control_raw_sha256=checked["raw_sha256"], date_control_matched_rows=len(top))
    report_receipt = provenance.receipt_envelope(datasource_tag=SZSE_XLSX, provider="SZSE", receipt_path=report,
                                                 raw_path=raw, endpoint=result["endpoint"], received_at=received,
                                                 parameters=params)
    derived = lane.receipt("history", datasource_tag=SZSE_METHOD, provider="SZSE", receipt_path=report, raw_path=raw,
                           endpoint=result["endpoint"], received_at=received,
                           parameters=dict(day=ds, method=SZSE_METHOD, native_receipt_id=report_receipt["receipt_id"],
                                           date_control_raw_sha256=checked["raw_sha256"], selection=selected_rows))
    _receipt_row(lane, "cn", report_receipt)
    for p, code, trading, name, *greeks in normalized:
        lane.add("cn", "option_risk_daily", ("SZSE", p, code, trading, name, session, SZSE_XLSX, *greeks,
                                             report_receipt["receipt_id"], None, None))
    clock = datetime.now(UTC).replace(tzinfo=None)
    for r in selected_rows:
        product, value = r["product"], r["iv"]
        expiry = date.fromisoformat(r["expiry"])
        lane.add("cn", "iv_history", (session, product, expiry, value, None, SZSE_METHOD))
        lane.add("history", "iv_observations_v2", (
            f"CN:SZSE:{product}", product, "CN", "SZSE", session, SZSE_METHOD, SZSE_METHOD, SZSE_METHOD, value, None,
            (expiry - session).days, expiry, None, None, None, derived["receipt_id"], derived["raw_sha256"], clock,
            "approximate_greek_inferred_IV_native_model_unconfirmed", "cross_source_inconsistent", "not_compared"))


def derive_dated_risk(home, root, session, release, venue, *, posted=False, out=None):
    """``screener-<venue>-risk`` (early dated request) or ``screener-<venue>-risk-posted``."""
    session = _day(session)
    ds = str(session)
    snap = lake.Release(home, release)
    name = f"screener-{venue}-risk" + ("-posted" if posted else "")
    lane = _new_lane(out or root, name, release)
    folder = _early(root, session, venue, posted)
    selected, gaps, held = {}, {}, []
    record = folder / "result.json"
    if not record.is_file():
        gaps[ds] = "unissued_after_hold"
    else:
        state = read(record)["state"]
        control = folder / "date-control" / "result.json"
        if state not in ("retained_workbook", "downloaded_validated"):
            gaps[ds] = state
        elif venue == "szse" and (not control.is_file() or read(control)["state"] != "downloaded_validated"):
            gaps[ds] = "dated_workbook_control_unavailable"
        elif venue == "sse":
            _add_sse_dated(lane, snap, folder, session, held, selected)
        else:
            _add_szse_dated(lane, snap, folder, session, held, selected)
    lane.outputs["validation.json"] = dict(input_release=release, selected=selected, held_dates=gaps,
                                           held_contracts=held, approximate_greek_inferred=venue == "szse", utc=now())
    return lane


def derive_publication_control(home, root, session, release, venue, *, out=None):
    """``<venue>-risk-publication-control``: the independent dated report that decides whether a
    posted re-request of the original endpoint is justified."""
    session = _day(session)
    ds = str(session)
    name = f"{venue}-risk-publication-control"
    lane = _new_lane(out or root, name, release)
    control = Path(root) / name
    early = _early(root, session, venue) / "result.json"
    prior = read(early)
    raw = Path(prior["raw_path"])
    assert lake.digest(raw) == prior["raw_sha256"]
    info = dict(day=ds, early=str(early), earlier_raw_sha256=prior["raw_sha256"])
    if venue == "sse":
        assert prior["state"] == "empty_no_replay" and read(raw)["result"] == []
    else:
        assert prior["state"] == "retained_workbook" and workbook_rows(raw.read_bytes()) == []
    signal = read(control / "result.json")
    positive, observed, meta = False, [], {}
    info.update(control=str(control / "result.json"), control_state=signal["state"])
    if signal["state"] == "retained_body":
        data = (control / "response.dat").read_bytes()
        assert lake.digest(control / "response.dat") == signal["raw_sha256"]
        try:
            if venue == "sse":
                observed = parse_export(data, session, "validation")
                positive = bool(observed)
                if positive:
                    rid = _source(lane, "cn", SSE_EXPORT, "SSE", control / "result.json", control / "response.dat",
                                  signal["endpoint"], signal["completed_utc"], signal["parameters"])
                    for row in parse_export(data, session, rid):
                        lane.add("cn", "option_risk_daily", row)
            else:
                observed, meta = json_rows(data, ds, 1)
                positive = bool(observed) and int(meta["recordcount"]) >= len(observed)
                info["official_recordcount"] = int(meta["recordcount"])
                for row in observed:
                    native_fields(row)
        except (KeyError, ValueError, AssertionError) as err:
            info.update(control_validation=type(err).__name__, detail=str(err)[:160])
            positive = False
    info.update(positive_publication=positive, observed_rows=len(observed),
                state="posted_original_found" if positive else "no_posted_dated_rows_in_independent_report")
    if positive:
        folder = _early(root, session, venue, posted=True)
        info["posted_receipt"] = str(folder / "result.json")
        if (folder / "result.json").is_file():
            r = read(folder / "result.json")
            info.update(state=r["state"], matched_rows=r.get("native_rows", 0) if r["state"] in (
                "downloaded_validated", "retained_workbook") else 0)
    lane.outputs["status.json"] = info
    return lane


# --------------------------------------------------------------------------- posted issues

def sse_product_links(selector):
    """Underlying security id -> native product selector, from the retained SSE symbol query."""
    _, raw = _original(Path(selector))
    doc = read(raw)
    values = doc.get("result", []) or (doc.get("pageHelp") or {}).get("data", [])
    links = {}
    for v in values:
        sec = v["UNDERLYING_SECURITY_ID"]
        assert sec not in links
        links[sec] = v["UNDERLYING_SYMBOL"]
    return links


def _selected_before(root, session, venue):
    found = {}
    for lane in (f"screener-{venue}-risk", f"screener-{venue}-risk-posted"):
        f = Path(root) / lane / "validation.json"
        if f.is_file():
            found.update({k: str(f) for k in read(f)["selected"].get(str(session), [])})
    return found


def _drop_prior_keys(lane, snap, prior):
    """Keep earlier immutable admissions; stage only keys a previous edition did not stage."""
    earlier = {}
    for path in prior:
        for table, art in read(path)["artifacts"].items():
            assert lake.digest(Path(art["path"])) == art["sha256"]
            earlier.setdefault(table, []).append(art["path"])
    overlaps = {}
    with lake.configured_connection() as db:
        for (store, table), rows in list(lane.rows.items()):
            dataset = store + "." + table
            if dataset not in earlier:
                continue
            definition = snap.table(store, table)
            order = [c["name"] for c in definition["schema"]]
            indices = [order.index(k) for k in definition["primary_key"]]
            cols = ",".join(map(lake.ident, definition["primary_key"]))
            seen = {tuple(map(str, r)) for r in db.execute(
                "SELECT DISTINCT " + cols + " FROM read_parquet(?,hive_partitioning=false)", [earlier[dataset]]).fetchall()}
            kept = [r for r in rows if tuple(str(r[j]) for j in indices) not in seen]
            overlaps[dataset] = len(rows) - len(kept)
            lane.rows[store, table] = kept
    for key in [k for k, v in lane.rows.items() if not v]:
        del lane.rows[key]
    lane.outputs["prior-admissions.json"] = dict(prior_stages=[str(p) for p in prior], previously_accepted_keys=overlaps)


def _sse_product_queries(root, name, session, links):
    """Retained per-product dated queries made under a publication signal (acquire_sse_products)."""
    docs = []
    for sec, symbol in sorted(links.items()):
        folder = Path(root) / name / str(session) / sec
        row = dict(day=str(session), instrument=sec, native_selector=symbol, receipt=str(folder / "result.json"))
        if not (folder / "result.json").is_file():
            row["state"] = "unissued"
        else:
            result = read(folder / "result.json")
            row["state"] = result["state"]
            if result["state"] == "retained_body":
                original = read(folder / "response.dat")["result"]
                if original:
                    obs = parse_json_report((folder / "response.dat").read_bytes(), session, "validation")
                    assert all(x[1] == sec for x in obs)
                    row.update(rows=len(obs), state="verified_native_name_rows")
                else:
                    row.update(rows=0, state="native_name_query_empty")
        docs.append(row)
    return docs


def derive_sse_issue_recovery(home, root, session, release, signal, selector, *, out=None):
    """``sse-posted-issue-recovery-<edition>``: a dated SSE latest issue posted after the close."""
    session = _day(session)
    ds = str(session)
    snap = lake.Release(home, release)
    origin = Path(signal)
    sig = read(origin)
    original = Path(sig["raw_path"])
    assert sig["state"] == "retained_original" and lake.digest(original) == sig["raw_sha256"]
    edition, observed, _, rows = issue_edition("sse", original.read_bytes())
    assert len(observed) == 1 and rows and min(observed) >= ds
    name = issue_lane("sse", edition)
    lane = _new_lane(out or root, name, release)
    links = sse_product_links(selector)
    assert sorted(links) == sorted(SSE_PRODUCTS)
    present = _selected_before(root, session, "sse")
    if set(present) == set(links):
        lane.outputs["outcomes.json"] = dict(covered_by_existing_stage=present, acquisitions=0)
        return lane
    if min(observed) == ds:
        counts = {sec: sum(v["CONTRACT_ID"].startswith(sec) for v in rows) for sec in links}
        assert sum(counts.values()) == len(rows)
        docs = [dict(day=ds, instrument=sec, native_selector=symbol, state="verified_native_name_rows",
                     kind="complete_latest_issue", receipt=str(origin), rows=counts[sec])
                for sec, symbol in links.items() if counts[sec]]
        missing = {sec: symbol for sec, symbol in links.items() if not counts[sec]}
        if missing:
            docs.extend(_sse_product_queries(root, name, session, missing))
    else:
        docs = _sse_product_queries(root, name, session, links)
    days = calendar(snap, session)
    assert session in days
    with lake.configured_connection() as db:
        all_terms = db.execute(
            "SELECT exchange_contract_id,contract_code,expiry,report_date,call_put,strike,adjustment_flag,source_receipt "
            "FROM (" + snap.query("cn", "option_contract_snapshots") + ") WHERE venue='SSE' AND source=? "
            "ORDER BY report_date", [SSE_TERMS]).fetchall()
        for directory in ("etf-contract-directories", *_previous_directory_lanes(root)):
            artifact = _stage_artifact(root, directory, "cn.option_contract_snapshots")
            if artifact:
                all_terms.extend(db.execute(
                    "SELECT exchange_contract_id,contract_code,expiry,report_date,call_put,strike,adjustment_flag,"
                    "source_receipt FROM read_parquet(?) WHERE venue='SSE' AND report_date<=?",
                    [artifact, session]).fetchall())
    terms, maturities = defaultdict(list), defaultdict(set)
    for id_, code, expiry, rd, side, strike, adj, receipt in all_terms:
        if expiry and (s := scheduled(code)) and adj == "否" and rd <= session and s <= expiry <= s + timedelta(days=15):
            terms[id_, code].append((rd, expiry, side, strike, receipt))
            maturities[s].add(expiry)
    checked, selections, native_count, dated = {}, [], 0, {}
    for entry in docs:
        sec = entry["instrument"]
        key = (ds, sec)
        assert key not in checked
        if entry["state"] != "verified_native_name_rows":
            checked[key] = entry["state"]
            continue
        receipt_note = Path(entry["receipt"])
        raw = receipt_note.with_name("response.dat")
        r = read(receipt_note)
        params = r["parameters"]
        whole = entry.get("kind") == "complete_latest_issue"
        assert r["http_status"] == 200 and r["retries"] == 0 and lake.digest(raw) == r["raw_sha256"]
        if whole:
            assert r["state"] == "retained_original" and params["trade_date"] == "" and params["contractSymbol"] == ""
            assert Path(r["request_path"]) == receipt_note.with_name("request.json")
            requested, completed = r["requested"], r["received_at"]
        else:
            claim = read(Path(r["semantic_claim"]))
            assert r["returncode"] == 0 and claim["request_path"] == str(receipt_note.with_name("request.json"))
            assert params["trade_date"] == ds.replace("-", "") and params["contractSymbol"] == links[sec]
            requested, completed = r["requested_utc"], r["completed_utc"]
        native = read(raw)["result"]
        normalized = parse_json_report(raw.read_bytes(), session, "validation")
        if whole:
            native = [v for v in native if v["CONTRACT_ID"].startswith(sec)]
            normalized = [v for v in normalized if v[1] == sec]
        assert len(native) == len(normalized) == entry["rows"] and {x[1] for x in normalized} == {sec}
        fields = ("DELTA_VALUE", "THETA_VALUE", "GAMMA_VALUE", "VEGA_VALUE", "RHO_VALUE", "IMPLC_VOLATLTY")
        assert {v[2]: (*v[7:12], v[-1]) for v in normalized} == {
            v["SECURITY_ID"]: tuple(Decimal(v[k]) for k in fields) for v in native}
        for v in normalized:
            assert (v[2], v[3]) not in dated
            dated[v[2], v[3]] = v[7:12]
        if sec in present:
            checked[key] = "prior_source_stage"
            continue
        source_note = note(lane, root, f"{ds}/{sec}/dated-source.json", dict(
            day=ds, original_response=str(raw), original_receipt=str(receipt_note),
            original_receipt_sha256=lake.digest(receipt_note), raw_sha256=r["raw_sha256"], exchange_query=params,
            raw_dated_rows=len(native), product=sec, acquisition_clock_day=requested[:10],
            request_envelope_day=r.get("day"), source_selector_roster=str(selector)))
        rid = _source(lane, "cn", SSE_JSON, "SSE", source_note, raw, r["endpoint"], completed, params)
        for row in parse_json_report(raw.read_bytes(), session, rid):
            if row[1] == sec:
                lane.add("cn", "option_risk_daily", row)
        native_count += len(native)
        known, later, subset = {}, [], []
        for v in native:
            s = scheduled(v["CONTRACT_ID"])
            if not s:
                continue
            e = next((x for x in days if x >= s), None)
            other = maturities.get(s, set())
            if len(other) == 1:
                other_exp = next(iter(other))
                assert not e or e == other_exp
                e = other_exp
            if e:
                known[s] = e
                subset.append(v)
            else:
                later.append(s)
        picked = sse_select(subset, session, sorted(set(known.values())), products=[sec])[0]
        expiry = date.fromisoformat(picked["expiry"])
        assert all((s - session).days > 30 + picked["days_from_target"] for s in later)
        evidence = []
        for id_, code in zip(picked["security_ids"], picked["contracts"], strict=True):
            candidates = terms.get((id_, code), [])
            match = _SSE_CODE.fullmatch(code)
            assert match and scheduled(code) <= days[-1] and next(x for x in days if x >= scheduled(code)) == expiry
            candidates = [v for v in candidates if v[1] == expiry and v[2] == match[2]
                          and Decimal(str(v[3])) == Decimal(match[5]) / 1000]
            if not candidates:
                break
            before = [v for v in candidates if v[0] <= session]
            chosen = max(before) if before else min(candidates)
            evidence.append(dict(security_id=id_, contract=code, expiry=str(expiry), terms_day=str(chosen[0]),
                                 terms_receipt=chosen[4], adjusted=False))
        if len(evidence) != 2:
            checked[key] = "selected_contract_terms_unavailable"
            continue
        proof = note(lane, root, f"{ds}/{sec}/selection.json", dict(
            day=ds, selection=picked, terms=evidence, calendar_parent=release, source_receipt=rid,
            raw_sha256=r["raw_sha256"], raw=str(raw)))
        derived = _source(lane, "history", SSE_METHOD, "SSE", proof, raw, r["endpoint"], completed,
                          dict(day=ds, method=SSE_METHOD, selection=picked, terms=evidence, raw_risk_receipt=rid))
        val = picked["iv"]
        lane.add("cn", "iv_history", (session, sec, expiry, val, None, SSE_METHOD))
        lane.add("history", "iv_observations_v2", (
            "CN:SSE:" + sec, sec, "CN", "SSE", session, SSE_METHOD, SSE_METHOD, SSE_METHOD, val, None,
            (expiry - session).days, expiry, None, None, None, derived, r["raw_sha256"],
            datetime.now(UTC).replace(tzinfo=None), "native_raw_checksum_verified_derived_daily_iv",
            "cross_source_inconsistent", "not_compared"))
        selections.append(dict(day=ds, product=sec, iv=val, proof=str(proof)))
        checked[key] = "verified_registered_selection"
    prior = sorted(p for p in Path(root).glob("sse-posted-issue-recovery*/normalized/stage.json")
                   if p.parents[1].name != name)
    _drop_prior_keys(lane, snap, prior)
    lane.outputs["outcomes.json"] = dict(
        native_risk_rows=native_count, additional_greek_export_rows=0, decisions=selections,
        outcomes=[dict(day=d, product=p, outcome=v) for (d, p), v in checked.items()], originals=docs,
        input_release=release)
    return lane


def derive_szse_posted_risk(home, root, session, release, signal, *, out=None, name=None, workbook=None,
                            control=None, mirror_evidence=None):
    """A dated SZSE workbook requested under a latest-issue publication signal.

    ``name`` defaults to ``szse-posted-issue-recovery-<edition>``; ``szse-posted-primary-risk``
    passes the primary-host workbook folder and the retained dated JSON control explicitly.
    """
    session = _day(session)
    ds = str(session)
    snap = lake.Release(home, release)
    origin = Path(signal)
    sig = read(origin)
    body = Path(sig["raw_path"])
    assert sig["state"] == "retained_original" and lake.digest(body) == sig["raw_sha256"]
    edition, observed, quantity, data = issue_edition("szse", body.read_bytes())
    assert observed and min(observed) >= ds and data and quantity > 0
    dedupe = name is None
    name = name or issue_lane("szse", edition)
    lane = _new_lane(out or root, name, release)
    folder = Path(workbook) if workbook else Path(root) / name / "originals" / ds / "szse-risk"
    control = Path(control) if control else folder / "date-control"
    visited = _selected_before(root, session, "szse")
    known_source = set()
    report = dict(day=ds, existing_selections=visited, originals={}, selections=[], remaining={}, terms_release=release)

    def finish(state):
        report["outcome"] = state
        if dedupe:
            prior = sorted(p for p in Path(root).glob("szse-posted-issue-recovery*/normalized/stage.json")
                           if p.parents[1].name != name)
            _drop_prior_keys(lane, snap, prior)
        lane.outputs["outcomes.json"] = report
        return lane
    if len(visited) == len(SZSE_PRODUCTS):
        return finish("four_already_selected")
    for key, path in (mirror_evidence or {}).items():
        _original(Path(path))
        report["originals"][key] = str(path)
    report["originals"]["dated_json"] = str(control / "result.json")
    if not (control / "result.json").is_file():
        return finish("unissued")
    ctrl = read(control / "result.json")
    if ctrl["state"] != "retained_body":
        return finish(ctrl["state"])
    assert lake.digest(control / "response.dat") == ctrl["raw_sha256"]
    received, = read(control / "response.dat")
    meta = received["metadata"]
    if (not received["data"] and int(meta["recordcount"]) == 0 and meta["catalogid"] == "option_hyfxzb"
            and meta["conditions"][0]["defaultValue"] == ds):
        report.update(official_count=0, tested_control_rows=0, native_display_date=meta["subname"])
        return finish("official_dated_risk_query_empty")
    first, meta = json_rows((control / "response.dat").read_bytes(), ds, 1)
    report["official_count"] = total = int(meta["recordcount"])
    report["tested_control_rows"] = len(first)
    if not first or total == 0:
        return finish("official_dated_risk_query_empty")
    for row in first:
        native_fields(row)
    report["originals"]["workbook"] = str(folder / "result.json")
    if not (folder / "result.json").is_file():
        return finish("unissued")
    wb = read(folder / "result.json")
    if wb["state"] != "retained_body":
        return finish(wb["state"])
    raw_path = folder / "response.dat"
    assert lake.digest(raw_path) == wb["raw_sha256"]
    rows = workbook_rows(raw_path.read_bytes())
    if len(rows) != total or rows[:len(first)] != first:
        return finish("workbook_does_not_match_dated_count_or_control")
    assert [int(r[0]) for r in rows] == list(range(1, total + 1))
    entries = [native_fields(row) for row in rows]
    assert len({v[1] for v in entries}) == len({v[2] for v in entries}) == total
    for filename in ("response.dat", "request.json"):
        _link(lane, root, f"validated/{filename}", folder / filename)
        _link(lane, root, f"validated/date-control/{filename}", control / filename)
    ctrl_note = note(lane, root, "validated/date-control/result.json", dict(
        ctrl, state="downloaded_validated", recordcount=total, rows=len(first), workbook_sha256=wb["raw_sha256"],
        original_receipt=str(control / "result.json"), original_receipt_sha256=lake.digest(control / "result.json")))
    wb_note = note(lane, root, "validated/result.json", dict(
        wb, state="retained_workbook", rows=total, original_receipt=str(folder / "result.json"),
        original_receipt_sha256=lake.digest(folder / "result.json"),
        control=str(Path(root) / name / "validated/date-control/result.json")))
    terms = {k: (code, exp_, rday, rid) for k, code, exp_, rday, rid in _latest_terms(
        snap, "SZSE", SZSE_TERMS, session, "exchange_contract_id,contract_code,expiry,report_date,source_receipt")}
    artifact = _stage_artifact(root, "etf-contract-directories", "cn.option_contract_snapshots")
    with lake.configured_connection() as db:
        if artifact:
            terms.update({k: (code, exp_, rday, rid) for k, code, exp_, rday, rid in db.execute(
                "SELECT exchange_contract_id,contract_code,expiry,report_date,source_receipt FROM read_parquet(?) "
                "WHERE venue='SZSE' AND report_date=?", [artifact, session]).fetchall()})
        for lane_name in ("screener-szse-risk", "screener-szse-risk-posted"):
            path = _stage_artifact(root, lane_name, "cn.option_risk_daily")
            if path:
                known_source.update((v[0], v[1]) for v in db.execute(
                    "SELECT contract,source FROM read_parquet(?) WHERE day=? AND venue='SZSE'", [path, session]).fetchall())
    days = [d for d in calendar(snap, session) if d >= session]
    selected = []
    for r in szse_eligibles(entries, days, session):
        sec = r["product"]
        exp_ = date.fromisoformat(r["expiry"])
        assert 7 <= (exp_ - session).days <= 90
        leg_terms = []
        for leg in r["legs"].values():
            t = terms.get(leg["contract"])
            if t and t[:2] == (leg["code"], exp_):
                leg_terms.append(dict(contract=leg["contract"], code=t[0], expiry=str(exp_), terms_day=str(t[2]),
                                      terms_receipt=t[3]))
        if sec in visited:
            continue
        if len(leg_terms) != 2:
            report["remaining"][sec] = dict(reason="selected_contract_terms_unconfirmed", selection=r)
            continue
        selected.append(r)
        report["selections"].append(dict(selection=r, terms=leg_terms))
    params = dict(wb["parameters"], date_control_result_sha256=lake.digest(ctrl_note),
                  date_control_raw_sha256=ctrl["raw_sha256"], date_control_matched_rows=len(first))
    workbook_id = _source(lane, "cn", SZSE_XLSX, "SZSE", wb_note, raw_path, wb["endpoint"], wb["completed"], params)
    for product, contract, code, cname, *greeks in entries:
        if (contract, SZSE_XLSX) not in known_source:
            lane.add("cn", "option_risk_daily", ("SZSE", product, contract, code, cname, session, SZSE_XLSX, *greeks,
                                                 workbook_id, None, None))
    if selected:
        derived = _source(lane, "history", SZSE_METHOD, "SZSE", wb_note, raw_path, wb["endpoint"], wb["completed"],
                          dict(day=ds, method=SZSE_METHOD, native_receipt_id=workbook_id,
                               date_control_raw_sha256=ctrl["raw_sha256"], selection=selected))
        for r in selected:
            sec, val, e = r["product"], r["iv"], date.fromisoformat(r["expiry"])
            lane.add("cn", "iv_history", (session, sec, e, val, None, SZSE_METHOD))
            lane.add("history", "iv_observations_v2", (
                "CN:SZSE:" + sec, sec, "CN", "SZSE", session, SZSE_METHOD, SZSE_METHOD, SZSE_METHOD, val, None,
                (e - session).days, e, None, None, None, derived, wb["raw_sha256"],
                datetime.now(UTC).replace(tzinfo=None), "approximate_greek_inferred_IV_native_model_unconfirmed",
                "cross_source_inconsistent", "not_compared"))
    rid = _source(lane, "cn", SZSE_JSON, "SZSE", control / "result.json", control / "response.dat", ctrl["endpoint"],
                  ctrl["completed"], ctrl["parameters"])
    for original_row in first:
        product, contract, code, cname, *greeks = native_fields(original_row)
        if (contract, SZSE_JSON) not in known_source:
            lane.add("cn", "option_risk_daily", ("SZSE", product, contract, code, cname, session, SZSE_JSON, *greeks,
                                                 rid, None, None))
    report["workbook_dated_contracts"] = len(rows)
    return finish("verified_dated_workbook")


# --------------------------------------------------------------------------- exchange option totals

def _integral(value):
    token = str(value).replace(",", "")
    assert re.fullmatch("[0-9]+", token), value
    return int(token)


def flow_endpoint(venue, day):
    if venue == "SSE":
        params = dict(isPagination="false", sqlId="COMMON_SSE_ZQPZ_YSP_QQ_SJTJ_MRTJ_CX", tradeDate=day.replace("-", ""))
    else:
        params = dict(SHOWTYPE="JSON", CATALOGID="ysprdzb", TABKEY="tab1", txtQueryDate=day, random="0.0652692406565949")
    return FLOW_ENDPOINTS[venue] + "?" + urlencode(params)


def flow_rows(venue, day, item, *, expected_url=None):
    """Exchange-reported ETF option totals by right, with independent count checks."""
    codes = set(PRODUCTS[venue.lower()])
    receipt_path, raw = Path(item["receipt_path"]), Path(item["raw_path"])
    rec = read(receipt_path)
    assert (rec["url"], rec["http_status"], rec["status"]) == (expected_url or flow_endpoint(venue, day), 200, "downloaded")
    assert raw.stat().st_size == rec["bytes"] and lake.digest(raw) == item["raw_sha256"] == rec["raw_sha256"]
    payload = read(raw)
    if venue == "SSE":
        data = payload["result"]
        assert not (payload["actionErrors"] or payload["fieldErrors"])
        assert payload["sqlId"] == "COMMON_SSE_ZQPZ_YSP_QQ_SJTJ_MRTJ_CX" and all(r["TRADE_DATE"] == day for r in data)
    else:
        report, = payload
        meta = report["metadata"]
        assert report["error"] is None or report["error"] == ""
        assert meta["catalogid"] == "ysprdzb" and meta["tabkey"] == "tab1"
        condition, = [c["defaultValue"] for c in meta["conditions"] if c["name"] == "txtQueryDate"]
        data = report["data"]
        assert condition == day and int(meta["recordcount"]) == len(data)
    columns = FLOW_COLUMNS[venue]
    assert {r[columns[0]] for r in data} == codes and len(data) == len(codes), (venue, day)
    identity = f"CN:{venue}:ETF:{{}}".format
    receipt = provenance.receipt_envelope(
        datasource_tag=FLOW_SOURCES[venue], provider=venue, receipt_path=receipt_path, raw_path=raw,
        endpoint=rec["url"], received_at=rec["received_at"],
        parameters=dict(dataset="cn_option_flow", venue=venue, day=day,
                        underlying_ids=sorted(identity(code) for code in codes),
                        native_measure="reported daily contract totals by option right"))
    result = []
    for entry in data:
        code, name, *fields = [entry[k] for k in columns]
        vol, call_vol, put_vol, oi, call_oi, put_oi = map(_integral, fields[:6])
        assert vol == call_vol + put_vol and oi == call_oi + put_oi
        top, bottom = (put_vol, call_vol) if venue == "SSE" else (put_oi, call_oi)
        stated = Decimal(str(fields[-1]).replace(",", "").rstrip("%"))
        assert bottom > 0
        pct = Decimal(top) * 100 / Decimal(bottom)
        target = pct.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
        assert abs(target - stated) <= Decimal("0.01")
        raw_note = dict(venue=venue, underlying_code=code, exchange_label=name, native_trading_day=day,
                        volume_contracts=vol, open_interest_contracts=oi, native_put_call_percent=str(stated),
                        native_put_call_denominator="volume" if venue == "SSE" else "open_interest",
                        historical_available_at=None, receipt_id=receipt["receipt_id"])
        if target != stated:
            two_step = pct.quantize(Decimal("0.001"), rounding=ROUND_HALF_UP).quantize(
                Decimal("0.01"), rounding=ROUND_HALF_UP)
            assert venue == "SSE" and two_step == stated, (venue, day, code, target, stated)
            raw_note["native_put_call_percent_validation"] = "matches_half_up_rounding_to_3_then_2_decimals"
        if venue == "SSE":
            raw_note.update(native_quoted_contract_count=entry["CONTRACT_VOLUME"], native_turnover_wan_cny=entry["TOTAL_MONEY"])
        result.append((date.fromisoformat(day), identity(code), FLOW_SOURCES[venue], call_oi, put_oi, None, None, None,
                       None, call_vol, put_vol, put_vol / call_vol if call_vol else None,
                       put_oi / call_oi if call_oi else None, None, FLOW_METHOD,
                       json.dumps(raw_note, sort_keys=True, ensure_ascii=False)))
    return result, receipt


def derive_option_totals(home, root, session, release, *, out=None, name="mainland-etf-options"):
    """Exchange ETF option daily totals captured under ``<lane>/capture.json``."""
    lane = _new_lane(out or root, name, release)
    capture = Path(root) / name / "capture.json"
    for item in read(capture)["items"] if capture.is_file() else []:
        if item["status"] != "validated":
            continue
        rows, receipt = flow_rows(item["venue"], item["day"], item)
        assert receipt["receipt_id"] == item["receipt_id"] and len(rows) == item["underlyings"]
        _receipt_row(lane, "cn", receipt)
        for row in rows:
            lane.add("cn", "option_flow_daily", row)
    return lane


# --------------------------------------------------------------------------- Sina listed ETF options

_SINA_LINE = re.compile(r'var hq_str_CON_(SO|OP)_([0-9]{8})="([^"]+)";')


def _sina_option_page(entry, contracts):
    path, receipt_path = Path(entry["raw"]), Path(entry["receipt_path"])
    assert entry["contracts"] == contracts
    expected = SINA_QUOTE_URL + ",".join(f"{field}_{c}" for c in contracts for field in ("CON_SO", "CON_OP"))
    assert all(read(receipt_path)[key] == entry[key] for key in ("url", "status", "http_status", "raw_sha256", "received_at"))
    assert entry["url"] == expected and entry["status"] == "downloaded" and entry["http_status"] == 200
    assert lake.digest(path) == entry["raw_sha256"] and path.stat().st_size == entry["bytes"]
    records = {}
    for line in path.read_bytes().decode("gb18030").splitlines():
        match = _SINA_LINE.fullmatch(line)
        assert match, line[:80]
        kind, symbol, payload = match.groups()
        assert (kind, symbol) not in records
        records[kind, symbol] = payload.split(",")
    assert set(records) == {(kind, s) for kind in ("SO", "OP") for s in contracts}
    return records


def derive_sina_listed_options(home, root, session, release, *, out=None, name="sina-listed-etf-options",
                               closing_quotes="etf-contract-closing-quotes",
                               directories=("etf-posted-contracts-and-volumes", "etf-contract-directories")):
    """Source-timestamped Sina quotes and vendor Greeks checked against the session's roster."""
    from zoneinfo import ZoneInfo
    session = _day(session)
    ds = str(session)
    lane = _new_lane(out or root, name, release)
    here, east = Path(root) / name, Path(root) / closing_quotes
    plan, raw = read(here / "plan.json"), read(here / "capture-progress.json")
    state = read(here / "capture.json")
    assert state["completed_batches"] == state["expected_batches"] == len(raw)
    assert plan["roster_sha256"] == lake.digest(east / "outcomes.json")
    roster = read(east / "outcomes.json")
    vendor, receipts = {}, {}
    for item in read(east / "capture.json")["pages"].values():
        receipt_path = Path(item["receipt"])
        assert lake.digest(receipt_path.with_suffix(".body")) == item["sha256"]
        diff = read(receipt_path.with_suffix(".body"))["data"]["diff"]
        for v in diff.values() if isinstance(diff, dict) else diff:
            vendor[v["f12"]] = v
            receipts[v["f12"]] = str(receipt_path)
    masters = [_required_artifact(root, d, "cn.option_contract_snapshots") for d in directories]
    with lake.configured_connection() as db:
        specs = {r[0]: r[1:] for r in db.execute(
            "SELECT exchange_contract_id,contract_code,underlying,venue,call_put,strike,expiry,source_receipt "
            "FROM read_parquet(?) WHERE report_date=?", [masters, ds]).fetchall()}
    assert set(specs) == set(vendor) == set(roster["dispositions"])
    zone = ZoneInfo("Asia/Shanghai")
    observed, grouping, volumes, interests, counts = {}, defaultdict(list), Counter(), Counter(), Counter()
    for number, batch in enumerate(plan["batches"]):
        pairs = _sina_option_page(raw[str(number)], batch)
        assert not observed.keys() & set(batch)
        for sec in batch:
            code, under, venue, side, strike, expiry, terms_id = specs[sec]
            fund = under.rsplit(":", 1)[-1]
            q, g = pairs["OP", sec], pairs["SO", sec]
            assert len(q) == 51 and len(g) == 17
            assert (g[12], q[36], q[45], date.fromisoformat(q[46])) == (code, fund, side, expiry)
            assert Decimal(q[7]) == Decimal(g[13]) == Decimal(str(strike))
            stamp = datetime.fromisoformat(q[32]).replace(tzinfo=zone)
            assert stamp.date() == session
            qty, oi = int(q[41]), int(q[5])
            assert qty >= 0 and oi >= 0
            key = fund + ":" + side
            volumes[key] += qty
            interests[key] += oi
            v = vendor[sec]
            matched_volume = (qty == v["f5"] if v["f5"] != "-" else qty == 0)
            trade = v["f5"] != "-" and v["f5"] > 0
            ohlc = (not trade or all(Decimal(q[i]) == Decimal(str(v[k])) for i, k in (
                (9, "f17"), (39, "f15"), (40, "f16"), (2, "f2"))))
            controls = matched_volume and ohlc
            counts["matched_volume"] += matched_volume
            counts["matched_traded_ohlcv"] += bool(trade and controls)
            counts["native_zero_for_eastmoney_omitted"] += bool(not trade and qty == 0)
            last = Decimal(q[2])
            greeks_match = (qty == int(g[4]) and last == Decimal(g[14]) and Decimal(q[39]) == Decimal(g[10])
                            and Decimal(q[40]) == Decimal(g[11]) and g[0] == q[37])
            delta, gamma, theta, vega, iv = map(Decimal, g[5:10])
            metrics = (delta, theta, gamma, vega, iv)
            positive_model = (all(x.is_finite() for x in metrics) and iv > 0 and gamma > 0 and vega > 0
                              and 0 < (delta if side == "C" else -delta) < 1)
            bid, ask = Decimal(q[1]), Decimal(q[3])
            bid_size, ask_size = int(q[0]), int(q[4])
            market = (bid >= 0 and ask >= 0 and bid_size >= 0 and ask_size >= 0 and (bid > 0) == (bid_size > 0)
                      and (ask > 0) == (ask_size > 0) and (not (bid > 0 and ask > 0) or bid <= ask) and (bid > 0 or ask > 0))
            valid_time = datetime.strptime("09:25", "%H:%M").time() <= stamp.time() <= datetime.strptime(
                "15:00", "%H:%M").time()
            quote = controls and valid_time and market
            risk = trade and qty > 0 and controls and greeks_match and positive_model
            counts["midnight_placeholder"] += stamp.time() == datetime.min.time()
            counts["two_sided_quotes"] += bool(quote and ask > 0 and bid > 0)
            counts["native_oi_differs_from_eastmoney"] += bool(v["f108"] != "-" and oi != v["f108"])
            observed[sec] = dict(possible_quote=quote, admissible_model=risk, zero_trades=qty == 0,
                                 verified_volume=matched_volume, verified_ohlc=ohlc, source_time=stamp.isoformat(),
                                 bid=bid, ask=ask, bid_size=bid_size, ask_size=ask_size, stamp=stamp, last=last,
                                 volume=qty, oi=oi, key=key, metrics=metrics, quote_proof=terms_id,
                                 provider_name=g[0])
            grouping[number].append(sec)
    assert observed.keys() == specs.keys()
    comparisons = {key: dict(sina_volume=volumes[key], official_volume=c["official_volume"],
                             sina_open_interest=interests[key], official_open_interest=c["official_open_interest"])
                   for key, c in roster["controls"].items()}
    outcomes = {}
    for number, batch in grouping.items():
        item = raw[str(number)]
        path, body = Path(item["receipt_path"]), Path(item["raw"])
        for tag, which in ((SINA_QUOTES, "possible_quote"), (SINA_RISK, "admissible_model")):
            chosen = [sec for sec in batch if observed[sec][which]]
            if not chosen:
                continue
            dataset = "cn_option_quotes" if which == "possible_quote" else "cn_option_risk"
            rid = _source(lane, "cn", tag, "Sina Finance", path, body, item["url"], item["received_at"], dict(
                dataset=dataset, contract_ids=sorted(chosen), day=ds, native_fields=["CON_SO", "CON_OP"],
                native_quote_timestamp="CON_OP field 32", independent_trade_source=EAST_OPTION_BARS,
                contract_directory_receipts=sorted({specs[sec][-1] for sec in chosen}),
                model_calculation_clock=None, historical_availability=None))
            for sec in chosen:
                code, under, venue, side, strike, _, terms_id = specs[sec]
                fund = under.rsplit(":", 1)[-1]
                x = observed[sec]
                if which == "possible_quote":
                    checks = comparisons[x["key"]]
                    oi = (x["oi"] if checks["sina_open_interest"] == checks["official_open_interest"]
                          and vendor[sec]["f108"] == x["oi"] else None)
                    evidence = dict(receipt_id=rid, contract_reference_receipt_id=terms_id,
                                    independent_close_source=receipts[sec], provider_quote_time=x["source_time"],
                                    bid_size=x["bid_size"], ask_size=x["ask_size"], native_traded_volume=x["volume"])
                    lane.add("cn", "option_quotes", (tag, venue, fund, sec, under, "OPT", strike, side,
                                                     x["stamp"].astimezone(UTC).replace(tzinfo=None),
                                                     x["last"] if x["volume"] else None, x["bid"] or None,
                                                     x["ask"] or None, oi, json.dumps(evidence, sort_keys=True)))
                else:
                    delta, theta, gamma, vega, iv = x["metrics"]
                    lane.add("cn", "option_risk_daily", (venue, fund, sec, code, x["provider_name"], session, tag,
                                                         delta, theta, gamma, vega, None, rid, None, iv))
                outcomes.setdefault(sec, []).append(tag)
    counts.update(published_quotes=sum(x["possible_quote"] for x in observed.values()),
                  vendor_model_contracts=sum(x["admissible_model"] for x in observed.values()))
    lane.outputs["outcomes.json"] = dict(
        session=ds, contracts=len(observed), counts=dict(counts), source_totals=comparisons,
        native_capture=str(here / "capture-progress.json"), native_capture_sha256=lake.digest(here / "capture-progress.json"),
        readback=str(east / "outcomes.json"), contract_outcomes={sec: dict(
            sources=outcomes.get(sec, []), source_time=x["source_time"], volume=x["volume"],
            volume_matches=x["verified_volume"]) for sec, x in sorted(observed.items())}, checked_utc=now())
    return lane


# --------------------------------------------------------------------------- BaoStock

def baostock_decode(receipt):
    """Decode one retained BaoStock frame and check it against the SDK's parsed rows."""
    receipt = Path(receipt)
    meta = read(receipt)
    body_path = receipt.with_suffix(".body")
    raw = body_path.read_bytes()
    assert meta["url"] == BAOSTOCK_URL
    assert meta["provider_code"] == "0" and len(raw) == meta["bytes"] and lake.digest(body_path) == meta["sha256"]
    _, message, length = raw[:21].decode("ascii").split("\x01")
    payload_end = 21 + int(length)
    assert raw.endswith(b"<![CDATA[]]>\n") and payload_end < len(raw)
    body = zlib.decompress(raw[21:payload_end]).decode("utf-8").rstrip("\n")
    parts = body.split("\x01")
    assert parts[0] == "0"
    if message == "99":
        assert parts[2] == "query_daily_history_k_AStock"
        record_json, field_csv = parts[4:6]
    else:
        assert message == "96" and parts[2] == "query_history_k_data_plus" and parts[4] == "1"
        record_json, code, field_csv, start, end, frequency, adjust = parts[6:13]
        assert meta["parameters"] == dict(code=code, fields=field_csv, start_date=start, end_date=end,
                                          frequency=frequency, adjustflag=adjust)
    fields = field_csv.split(",")
    rows = json.loads(record_json)["record"]
    assert read(receipt.with_name(receipt.stem + ".sdk.json")) == dict(fields=fields, rows=rows)
    assert fields[:12] == BAOSTOCK_FIELDS.split(",") and len(fields) == len(set(fields))
    return meta, [dict(zip(fields, row, strict=True)) for row in rows]


def baostock_status(row):
    if row["adjustflag"] != "3":
        return "unqualified"
    try:
        volume, amount = (Decimal(row[k]) if row[k] else None for k in ("volume", "amount"))
        o, h, low, c, prior = (Decimal(row[k]) for k in ("open", "high", "low", "close", "preclose"))
    except InvalidOperation:
        return "unqualified"
    if not all(value.is_finite() for value in (o, h, low, c, prior, volume, amount) if value is not None):
        return "unqualified"
    no_activity = (volume, amount) in ((None, None), (0, 0))
    if row["tradestatus"] == "0" and no_activity and o == h == low == c == prior and c > 0:
        return "suspension"
    if row["tradestatus"] == "1" and volume and amount and volume > 0 and amount > 0 and 0 < low <= min(o, c) <= max(o, c) <= h:
        return "traded"
    return "unqualified"


def stock_universe(snap, session):
    """CSI 300/500/1000 members from the latest constituent observation on or before ``session``."""
    with lake.configured_connection() as con:
        con.execute("CREATE VIEW membership AS " + snap.query("reference", "cn_index_constituent_observations"))
        day, = con.execute("SELECT max(day) FROM membership WHERE source='csi_constituent_workbook' AND "
                           "index_code IN ('000300','000905','000852') AND day<=?", [_day(session)]).fetchone()
        rows = con.execute("SELECT instrument_id,index_code FROM membership WHERE day=? AND "
                           "source='csi_constituent_workbook' AND index_code IN ('000300','000905','000852')",
                           [day]).fetchall()
    assert Counter(c for _, c in rows) == {"000300": 300, "000905": 500, "000852": 1000}
    result = dict(rows)
    assert len(result) == len(rows) == 1800
    return result


def derive_baostock_stocks(home, root, session, release, *, out=None, name="baostock"):
    """BaoStock whole-market A-share day, restricted to the CSI 300/500/1000 roster."""
    session = _day(session)
    snap = lake.Release(home, release)
    lane = _new_lane(out or root, name, release)
    status = read(Path(root) / name / "status.json")
    dates = sorted(status["succeeded"])
    if not dates:
        return lane
    assert dates == [str(session)]
    roster = stock_universe(snap, session)
    bars, count = {}, Counter()
    for receipt in (Path(root) / name / (d + ".json") for d in dates):
        meta, rows = baostock_decode(receipt)
        params = meta.get("parameters", {})
        observed_day = date.fromisoformat(receipt.stem)
        assert params == {"day": observed_day.isoformat()}
        received = datetime.fromisoformat(meta["finished_at"])
        envelope = lane.receipt("cn", datasource_tag=BAOSTOCK_STOCKS, provider="BaoStock", receipt_path=receipt,
                                raw_path=receipt.with_suffix(".body"), endpoint=meta["url"],
                                parameters={**params, "method": "query_daily_history_k_AStock"},
                                received_at=received.astimezone(UTC).replace(tzinfo=None))
        seen, held = set(), []
        for native in rows:
            day = date.fromisoformat(native["date"])
            assert day == observed_day
            exchange, code = native["code"].split(".")
            venue = {"sh": "SSE", "sz": "SZSE"}.get(exchange)
            instrument = f"CN:{venue}:EQUITY:{code}"
            if instrument not in roster:
                continue
            key = (instrument, day)
            assert key not in seen
            seen.add(key)
            state = baostock_status(native)
            count[state] += 1
            if state == "suspension":
                held.append((instrument, venue, native))
            if state != "traded":
                continue
            volume = Decimal(native["volume"])
            assert volume == volume.to_integral_exact() and 0 < volume < 2 ** 53
            bar = (BAOSTOCK_STOCKS, venue, instrument, code, "equity", day, "raw",
                   *(float(Decimal(native[k])) for k in ("open", "high", "low", "close")),
                   int(volume), "shares", float(Decimal(native["amount"])), "CNY", None, received,
                   envelope["receipt_id"])
            assert bars.setdefault(key, bar)[:16] == bar[:16], key
        count["omitted"] += len(roster) - len(seen)
        if held:
            rid = _source(lane, "reference", BAOSTOCK_STATUS, "BaoStock", receipt, receipt.with_suffix(".body"),
                          meta["url"], meta["finished_at"], dict(day=receipt.stem, method="query_daily_history_k_AStock"))
            for iid, venue, r in held:
                lane.add("reference", "cn_equity_tradability", (
                    iid, venue, receipt.stem, "suspension", BAOSTOCK_STATUS, BAOSTOCK_STATUS_METHOD, None,
                    meta["finished_at"], rid, "raw_checksum_verified", json.dumps(dict(
                        code=r["code"], native_tradestatus=r["tradestatus"], prior_close=r["preclose"],
                        raw_volume=r["volume"], raw_notional=r["amount"]))))
    for bar in bars.values():
        lane.add("cn", "equity_daily", bar)
    lane.notes.update(dict(count))
    return lane


def _bao_bars(receipt, native, days, flag, adj, controls, checks):
    info, rows = baostock_decode(receipt)
    assert len(rows) == len({r["date"] for r in rows})
    bars, reasons = {}, {}
    for row in rows:
        d = row["date"]
        assert d in days and row["code"] == native
        if row["adjustflag"] != flag:
            reasons[d] = "native_adjustment_flag_differs"
            continue
        o, h, low, c = [Decimal(row[f]) for f in ("open", "high", "low", "close")]
        assert 0 < low <= min(o, c) <= max(o, c) <= h
        vol, amount = (Decimal(row[f]) for f in ("volume", "amount"))
        assert vol.is_finite() and amount.is_finite() and int(vol) == vol and vol >= 0 and amount >= 0
        if adj == "raw" and vol and low * vol - 1 <= amount <= h * vol + 1 and controls.get(d) == (float(c), int(vol)):
            checks[0] += 1
        bars[d] = (o, h, low, c, vol, amount)
    return info, rows, bars, reasons


def derive_baostock_etfs(home, root, session, release, *, out=None, name="baostock-cash-etfs",
                         sina_lane="mainland-sina-etf-cash"):
    """BaoStock dated raw and qfq closes and share volume for the nine option-ETF underlyings."""
    session = _day(session)
    ds = str(session)
    snap = lake.Release(home, release)
    lane = _new_lane(out or root, name, release)
    src = "baostock_etf_daily"
    folder = Path(root) / name
    aliases = sorted((iid, symbols.for_source(iid, src)) for iid in ETFS)
    previous = previous_session(snap, session)
    base = _stage_artifact(root, sina_lane, "cn.equity_daily")
    controls = {}
    target = snap.query("cn", "equity_daily")
    with lake.configured_connection() as db:
        if base:
            for iid, day, c, v in db.execute("SELECT instrument_id,day,close,volume_native FROM read_parquet(?) "
                                              "WHERE volume_native IS NOT NULL", [base]).fetchall():
                controls.setdefault(iid, {})[str(day)] = (float(c), int(v))
        prior_share_controls = {i for i, in db.execute(
            "SELECT DISTINCT b.instrument_id FROM (" + target + ") b JOIN (" + target + ") o ON "
            "b.instrument_id=o.instrument_id AND b.day=o.day AND b.close=o.close AND b.volume_native=o.volume_native "
            "WHERE b.source='baostock_etf_daily' AND o.source='sina_etf_daily' AND b.adjustment='raw' AND "
            "o.adjustment='raw' AND b.volume_unit='shares' AND o.volume_unit='shares' AND b.day=? AND "
            "b.volume_native>0", [previous]).fetchall()}
    results, frames, checks = {}, {}, [0]
    for iid, native in aliases:
        for adj, flag in (("raw", "3"), ("qfq", "2")):
            key = adj + "-" + native.replace(".", "-")
            p = folder / (key + ".json")
            if not p.exists():
                results[key] = dict(held="unissued", days=[])
                continue
            if read(p).get("provider_code") != "0":
                results[key] = dict(native_code=read(p).get("provider_code"), days=[])
                continue
            info, rows, bars, reasons = _bao_bars(p, native, [ds], flag, adj, controls.get(iid, {}), checks)
            frames[iid, adj] = (p, info, bars)
            results[key] = dict(retrieved_rows=len(rows), days=sorted(bars), receipt=str(p), source_conditions=reasons)
    checked = checks[0]
    for (iid, adj), (p, info, bars) in frames.items():
        if not bars:
            continue
        rid = _source(lane, "cn", src, "BaoStock", p, p.with_suffix(".body"), info["url"], info["finished_at"],
                      dict(dataset="cn_equity_daily", native_parameters=info["parameters"], instrument_id=iid,
                           adjustment=adj, dates=sorted(bars)))
        for d, (o, h, low, c, vol, amount) in bars.items():
            raw = frames.get((iid, "raw"), (None, None, {}))[2].get(d)
            share_unit = bool((checked or iid in prior_share_controls) and raw and raw[-2:] == (vol, amount)
                              and vol > 0 and raw[2] * vol - 1 <= amount <= raw[1] * vol + 1)
            lane.add("cn", "equity_daily", (src, iid.split(":")[1], iid, iid.split(":")[-1], "ETF", d, adj, o, h, low, c,
                                            int(vol) if share_unit else None, "shares" if share_unit else None,
                                            amount if share_unit else None, "CNY" if share_unit else None, None,
                                            info["finished_at"], rid))
    lane.outputs["status.json"] = dict(pin=release, days=[ds], scope=list(ETFS), unmapped={}, per_request=results,
                                       independent_close_and_share_volume_checks=checked,
                                       historical_verified_same_fund_share_units=sorted(prior_share_controls), utc=now())
    return lane


def derive_baostock_indices(home, root, session, release, *, out=None, name="baostock-cash-indices"):
    """BaoStock raw SSE index closes (index points; no volume) for the CFFEX index-option underlyings."""
    session = _day(session)
    ds = str(session)
    lane = _new_lane(out or root, name, release)
    src = "baostock_index_daily"
    results = {}
    for code in INDICES:
        iid = f"CN:SSE:INDEX:{code}"
        native = symbols.for_source(iid, src)
        key = "raw-" + native.replace(".", "-")
        receipt = Path(root) / name / (key + ".json")
        params = dict(code=native, fields=BAOSTOCK_FIELDS, start_date=ds, end_date=ds, frequency="d", adjustflag="3")
        if not receipt.is_file():
            results[iid] = dict(state="unissued", dates=[])
            continue
        if read(receipt).get("provider_code") != "0":
            results[iid] = dict(provider_code=read(receipt).get("provider_code"), dates=[])
            continue
        info, rows = baostock_decode(receipt)
        assert all(row["code"] == native and row["date"] == ds and row["adjustflag"] == "3" for row in rows)
        sessions = sorted(row["date"] for row in rows)
        assert len(set(sessions)) == len(rows)
        rid = _source(lane, "cn", src, "BaoStock", receipt, receipt.with_suffix(".body"), info["url"], info["finished_at"],
                      dict(dataset="cn_equity_daily", instrument_id=iid, native_parameters=params, days=sessions,
                           price_unit="index points"))
        for row in rows:
            o, h, low, c = [Decimal(row[f]) for f in ("open", "high", "low", "close")]
            assert 0 < low <= min(o, c) <= max(o, c) <= h and Decimal(row["preclose"]) > 0
            lane.add("cn", "equity_daily", (src, "SSE", iid, code, "index", row["date"], "raw", o, h, low, c,
                                            None, None, None, None, None, info["finished_at"], rid))
        results[iid] = dict(dates=sessions, raw_sha256=info["sha256"], receipt=str(receipt))
    lane.outputs["status.json"] = dict(pin=release, as_of=[ds], source=src, results=results, utc=now())
    return lane


def baostock_factor_outcomes(root, session, *, name="baostock-etf-factors", scope=(FORWARD_CONTROL, *FORWARD_TARGETS),
                             window_start=None):
    """Outcomes of the retained BaoStock adjustment-factor lookups (evidence only; no stage).

    ``window_start`` is the first day of the per-fund ``query_adjust_factor`` window; by default
    the first day of the session's month, which is how the December lookups were requested.
    """
    session = _day(session)
    ds = str(session)
    window_start = str(window_start or session.replace(day=1))
    natives = {symbols.for_source(s, "baostock_etf_daily"): s for s in scope}
    items = [(ds, "query_daily_adjust_factor", {"date": ds})]
    items += [(code.replace(".", "-"), "query_adjust_factor", dict(code=code, start_date=window_start, end_date=ds))
              for code in natives]
    outcomes = {}
    for key, method, params in items:
        receipt = Path(root) / name / (key + ".json")
        inf = read(receipt)
        raw = receipt.with_suffix(".body")
        assert lake.digest(raw) == inf["sha256"] and inf["parameters"] == dict(method=method, **params)
        if inf["provider_code"] != "0":
            outcomes[key] = dict(provider_code=inf["provider_code"], receipt=str(receipt))
            continue
        b = raw.read_bytes()
        assert b.endswith(b"<![CDATA[]]>\n")
        _, _, size = b[:21].decode().split("\x01")
        cut = 21 + int(size)
        try:
            body = zlib.decompress(b[21:cut]).decode().rstrip("\n")
        except zlib.error:
            content, checksum = b[:-13].decode().rsplit("\x01", 1)
            assert len(content[21:]) == int(size) and zlib.crc32(content.encode()) == int(checksum)
            body = content[21:]
        parts = body.split("\x01")
        assert parts[0] == "0" and parts[2] == method and parts[3] == "anonymous"
        if method == "query_daily_adjust_factor":
            entries, fields = json.loads(parts[4])["record"], parts[5].split(",")
        else:
            assert (parts[4], parts[7], parts[8], parts[9]) == ("1", params["code"], params["start_date"], params["end_date"])
            entries = json.loads(parts[6])["record"] if parts[6] else []
            fields = parts[10].split(",")
        assert read(receipt.with_name(receipt.stem + ".sdk.json")) == dict(fields=fields, rows=entries)
        rows = [dict(zip(fields, row, strict=True)) for row in entries]
        outcomes[key] = dict(provider_code="0", receipt=str(receipt), raw_sha256=inf["sha256"], fields=fields,
                             rows=len(rows), matches=[r for r in rows if r.get("code") in natives])
    return outcomes


# --------------------------------------------------------------------------- Eastmoney cash

def derive_eastmoney_cash(home, root, session, release, kind, *, out=None):
    """``mainland-cash-etf`` (raw/qfq ETF; ``etf-remaining`` continues its unissued keys) or
    ``mainland-cash-index`` (raw index) Eastmoney closes."""
    session = _day(session)
    ds = str(session)
    name = "mainland-cash-" + kind
    lane = _new_lane(out or root, name, release)
    folder = Path(root) / name
    status = read(folder / "status.json") if (folder / "status.json").is_file() else {"states": {}}
    for key, state in status["states"].items():
        if state != "validated":
            continue
        iid, adj = key.rsplit("-", 1)
        if kind.startswith("etf"):
            secid = symbols.for_source(iid, "eastmoney_etf")
            params = {"fields1": "f1,f2,f3,f4,f5,f6", "fields2": "f51,f52,f53,f54,f55,f56,f57,f58,f59,f60,f61,f116",
                      "klt": "101", "fqt": "0" if adj == "raw" else "1", "beg": session.strftime("%Y%m%d"),
                      "end": session.strftime("%Y%m%d"), "secid": secid, "ut": "7eea3edcaed734bea9cbfc24409ed989"}
            receipt = folder / "raw" / (sha256(json.dumps(params, sort_keys=True).encode()).hexdigest() + ".json")
            rec = read(receipt)
            body = (receipt.parent / rec["body_file"]).read_bytes()
            assert lake.digest(receipt.parent / rec["body_file"]) == rec["sha256"]
            data = cn_etf.parse(body, rec, receipt, start=session, end=session, adjustment=adj, instrument_id=iid)
            assert {str(r[5]) for r in data} <= {ds}
            rid = _source(lane, "cn", "eastmoney_etf", "Eastmoney", receipt, receipt.parent / rec["body_file"], rec["url"],
                          rec["retrieved_at"], dict(dataset="cn_equity_daily", instrument_id=iid, adjustment=adj,
                                                    days=sorted(str(row[5]) for row in data), parameters=rec["parameters"]))
            for row in data:
                lane.add("cn", "equity_daily", (*row[:-1], rid))
        else:
            code = iid.rsplit(":", 1)[1]
            sub = folder / code
            rec, raw = read(sub / "result.json"), sub / "response.json"
            assert rec["status"] == "validated" and lake.digest(raw) == rec["raw_sha256"]
            payload = read(raw)
            data = payload["data"]
            assert payload["rc"] == 0 and (data["market"], data["code"], data["name"]) == (1, code, INDICES[code][0])
            prices = {}
            for entry in data["klines"]:
                day, opening, closing, high, low, *extra = entry.split(",")
                assert day == ds and day not in prices and len(extra) == 6
                o, h, lo, c = map(Decimal, (opening, high, low, closing))
                assert 0 < lo <= min(o, c) <= max(o, c) <= h
                prices[day] = o, h, lo, c
            rid = _source(lane, "cn", EAST_INDEX, "Eastmoney", sub / "result.json", raw, rec["url"], rec["received_utc"],
                          dict(dataset="cn_equity_daily", instrument_id=iid, native_symbol=symbols.for_source(iid, EAST_INDEX),
                               days=sorted(prices), option_root=INDICES[code][1], price_unit="index points",
                               adjustment="raw"))
            for d, values in prices.items():
                lane.add("cn", "equity_daily", (EAST_INDEX, "SSE", iid, code, "index", d, "raw", *values,
                                                None, None, None, None, None, rec["received_utc"], rid))
    return lane


# --------------------------------------------------------------------------- Sina ETF cash

def sina_history_rows(raw, native):
    """Decode Sina's encoded daily history (``hisdata_klc2/klc_kl.js``) with its own JS decoder."""
    from akshare.stock.cons import hk_js_decode
    from py_mini_racer import py_mini_racer
    text = raw.read_bytes().split(b";", 1)[0].decode("ascii")
    match = re.fullmatch(r'\s*var\s+(\w+)\s*=\s*("(?:[A-Za-z0-9+/_=-]+)")\s*', text)
    if not match or native not in match[1].lower():
        return None
    js = py_mini_racer.MiniRacer()
    js.eval(hk_js_decode)
    return js.call("d", json.loads(match[2]))


def sina_closing_quotes(raw, natives, session):
    """Native closing quotes dated ``session``: native -> (open, high, low, close, volume, amount), prior close."""
    flows, prior = {}, {}
    for line in raw.read_bytes().decode("gb18030").splitlines():
        match = re.fullmatch(r'var hq_str_(\w+)="([^"]*)";', line)
        if not match or not match[2]:
            continue
        v, nat = match[2].split(","), match[1]
        assert nat in natives and nat not in flows
        if len(v) > 30 and v[30] == str(session):
            flows[nat] = tuple(Decimal(v[i]) for i in (1, 4, 5, 3, 8, 9))
            prior[nat] = Decimal(v[2])
    return flows, prior


def derive_sina_cash(home, root, session, release, *, out=None, name="sina-posted-etf-cash"):
    """Sina dated raw ETF history, checked against the native closing quote of the session."""
    session = _day(session)
    ds = str(session)
    snap = lake.Release(home, release)
    lane = _new_lane(out or root, name, release)
    folder = Path(root) / name
    scope = {iid: symbols.for_source(iid, "sina_etf_daily") for iid in ETFS}
    with lake.configured_connection() as db:
        existing = set(db.execute("SELECT instrument_id,day::VARCHAR FROM (" + snap.query("cn", "equity_daily") + ") "
                                  "WHERE source='sina_etf_daily' AND day=? AND instrument_id=ANY(?)",
                                  [session, list(scope)]).fetchall())
    quotes = read(folder / "native-closing-quotes.json") if (folder / "native-closing-quotes.json").is_file() else {}
    flows = {}
    if quotes.get("status") == "downloaded":
        assert lake.digest(folder / "native-closing-quotes.body") == quotes["raw_sha256"]
        flows, _ = sina_closing_quotes(folder / "native-closing-quotes.body", set(scope.values()), session)
    status = {}
    for sym, native in scope.items():
        receipt = folder / (native + ".json")
        if not receipt.is_file():
            status[native] = {"reason": "unissued"}
            continue
        q = read(receipt)
        if q.get("http_status") in (429, 403):
            status[native] = {"reason": "source_refusal"}
            break
        if q.get("status") != "downloaded":
            status[native] = {"reason": q.get("status")}
            continue
        raw = folder / (native + ".body")
        assert lake.digest(raw) == q["raw_sha256"]
        history = sina_history_rows(raw, native)
        if history is None:
            status[native] = {"reason": "native_history_identity_unconfirmed"}
            continue
        data, notes, precision = {}, {}, {}
        for row in history:
            d = row["date"][:10] if isinstance(row["date"], str) else str(row["date"])[:10]
            if d != ds or (sym, d) in existing:
                continue
            assert d not in data
            vals = tuple(Decimal(str(row[k])) for k in ("open", "high", "low", "close", "volume", "amount"))
            o, h, low, c, vol, amt = vals
            if not (all(v.is_finite() for v in vals) and 0 < low <= min(o, c) <= max(o, c) <= h and vol == int(vol) > 0
                    and amt > 0 and low <= amt / vol <= h):
                notes[d] = "native_bar_quality"
                continue
            if native in flows and d == ds:
                quote_values = flows[native]
                same_ohlcv = vals[:5] == quote_values[:5]
                amt_diff = amt - quote_values[5]
                rounded_agreement = amt == amt.to_integral_value() and abs(amt_diff) < Decimal("0.5")
                precision[d] = {"ohlcv_equal": same_ohlcv, "daily_turnover": str(amt),
                                "closing_quote_turnover": str(quote_values[5]), "difference_cny": str(amt_diff)}
                if not same_ohlcv or (amt_diff != 0 and not rounded_agreement):
                    notes[d] = "closing_quote_conflict"
                    continue
            data[d] = vals
        if data:
            rid = _source(lane, "cn", "sina_etf_daily", "Sina Finance", receipt, raw, q["url"], q["received_at"], dict(
                dataset="cn_equity_daily", instrument_id=sym, native_symbol=native, adjustment="raw", days=sorted(data),
                history_fields=["open", "high", "low", "close", "volume", "amount"], quote_control=quotes.get("raw_sha256"),
                dated_close_control=native in flows and ds in data))
            for d, vals in data.items():
                lane.add("cn", "equity_daily", ("sina_etf_daily", sym.split(":")[1], sym, sym.rsplit(":", 1)[1], "ETF", d,
                                                "raw", *vals[:5], "shares", vals[5], "CNY", None, q["received_at"], rid))
        status[native] = {"downloaded_dates": sorted(data), "held": notes, "turnover_control": precision,
                          "closing_quote_matched": native in flows and ds in data}
    lane.outputs["status.json"] = dict(input_release=release, days=[ds], mapped=scope, unmapped={}, results=status,
                                       quote_rows=len(flows), utc=now())
    lane.outputs["quote-precision-check.json"] = dict(utc=now(), native_quote_sha256=quotes.get("raw_sha256"),
                                                      by_symbol={n: v.get("turnover_control") for n, v in status.items()})
    return lane


def derive_sina_forward(home, root, session, release, *, out=None, name="sina-posted-etf-forward",
                        cash_lane="sina-posted-etf-cash", bao_lane="baostock-cash-etfs",
                        factors_lane="sina-etf-forward-factors", bao_factors_lane="baostock-etf-factors",
                        window_start=None):
    """Sina qfq ETF closes for a source-verified neutral forward-factor interval.

    Qualifies only when the latest native Sina forward factor is neutral (f=1, s=1, u=0) and no
    later than the session, BaoStock reports no adjustment event for the target in the lookup
    window, dated raw OHLCV agrees between Sina and BaoStock, and the Sina closing quote's prior
    close equals the published previous-session Sina close.
    """
    session = _day(session)
    ds = str(session)
    days = [ds]
    snap = lake.Release(home, release)
    lane = _new_lane(out or root, name, release)
    root = Path(root)
    scope = [FORWARD_CONTROL, *FORWARD_TARGETS]
    se = read(root / factors_lane / "status.json")["results"]
    be = read(root / bao_factors_lane / "status.json")["results"]
    window_start = str(window_start or session.replace(day=1))
    fresh = baostock_factor_outcomes(root, session, name=bao_factors_lane, window_start=window_start)
    assert {k: fresh[k] for k in be} == be, "BaoStock factor status differs from its retained receipts"
    inputs = {lane_name: _stage_artifact(root, lane_name, "cn.equity_daily") for lane_name in (bao_lane, cash_lane)}
    if not all(inputs.values()):
        lane.outputs["status.json"] = dict(day=ds, qualified={}, reason="dated_native_price_input_unavailable",
                                           missing_sources=[k for k, v in inputs.items() if not v],
                                           source_stages={k: str(root / k / "normalized/stage.json") for k in inputs})
        return lane
    files = list(inputs.values())
    with lake.configured_connection() as db:
        rows = db.execute("SELECT source,instrument_id,day::VARCHAR,adjustment,open,high,low,close,volume_native,"
                          "volume_unit,turnover_native,currency,receipt_reference FROM read_parquet(?) WHERE "
                          "instrument_id=ANY(?)", [files, scope]).fetchall()
        previous_closes = dict(db.execute(
            "SELECT instrument_id,close FROM (" + snap.query("cn", "equity_daily") + ") WHERE source='sina_etf_daily' "
            "AND adjustment='raw' AND day=? AND instrument_id=ANY(?)", [previous_session(snap, session), scope]).fetchall())
    assert len(previous_closes) == len(scope)
    prices = {(r[0], r[1], r[2], r[3]): r[4:] for r in rows}
    control_events = be[symbols.for_source(FORWARD_CONTROL, "baostock_etf_daily").replace(".", "-")]["matches"]
    assert all(Decimal(e["foreAdjustFactor"]) == 1 for e in control_events)
    for d in days:
        q = be[d]
        assert q["provider_code"] == "0" and q["rows"] > 0 and not q["matches"]
        receipt = Path(q["receipt"])
        native = read(receipt.with_name(receipt.stem + ".sdk.json"))
        assert {row[native["fields"].index("dividOperateDate")] for row in native["rows"]} == {d}
    evidence_by_code = {}
    for iid in scope:
        native = symbols.for_source(iid, "sina_etf_daily")
        baon = symbols.for_source(iid, "baostock_etf_daily").replace(".", "-")
        b = be[baon]
        assert b["provider_code"] == "0" and (iid == FORWARD_CONTROL or b["rows"] == 0)
        sn = se[iid]
        meta, raw = Path(sn["receipt"]), Path(sn["raw"])
        factor_note = read(meta)
        assert lake.digest(raw) == sn["raw_sha256"] == factor_note["raw_sha256"]
        assert factor_note["url"].endswith("/" + native + "/qfq.js")
        text = raw.read_text("ascii")
        match = re.fullmatch(r"\s*var\s+" + native + r"qfq\s*=\s*(\{.*\})\s*;?\s*(?:/\*[A-Za-z0-9+/=\s]*\*/\s*)?",
                             text, re.DOTALL)
        assert match
        obj = json.loads(match[1])
        events = obj["data"]
        assert obj["total"] == len(events) > 0
        timeline = sorted((v["d"], Decimal(v["f"]), Decimal(v["s"]), Decimal(v["u"])) for v in events)
        assert len({v[0] for v in timeline}) == len(timeline) and timeline[-1][0] <= days[0]
        assert timeline[-1][1:] == (Decimal(1), Decimal(1), Decimal(0))
        if iid == FORWARD_CONTROL:
            # The control's latest BaoStock event in the window is the latest native Sina factor date.
            if control_events:
                assert timeline[-1][0] == max(e["dividOperateDate"] for e in control_events)
            else:
                assert timeline[-1][0] < window_start
        lane_dir = root / cash_lane
        qc = read(lane_dir / "status.json")["results"][native]
        assert qc["closing_quote_matched"] and qc["downloaded_dates"] == days
        raw_note = lane_dir / (native + ".json")
        orig = read(raw_note)
        barraw = lane_dir / (native + ".body")
        assert lake.digest(barraw) == orig["raw_sha256"]
        qnote, qraw = lane_dir / "native-closing-quotes.json", lane_dir / "native-closing-quotes.body"
        assert lake.digest(qraw) == read(qnote)["raw_sha256"]
        quote = [line for line in qraw.read_bytes().decode("gb18030").splitlines()
                 if line.startswith("var hq_str_" + native + "=")]
        assert len(quote) == 1
        fields = quote[0].split('"')[1].split(",")
        assert fields[30] == days[-1] and Decimal(fields[2]) == Decimal(str(previous_closes[iid]))
        source_pairs = [(meta, raw), (raw_note, barraw), (qnote, qraw)]
        for k in (baon, *days):
            note_b = Path(be[k]["receipt"])
            body = note_b.with_suffix(".body")
            assert lake.digest(body) == be[k]["raw_sha256"]
            source_pairs.append((note_b, body))
        checks = []
        for d in days:
            rawbar, baobar = prices["sina_etf_daily", iid, d, "raw"], prices["baostock_etf_daily", iid, d, "raw"]
            assert rawbar[:6] == baobar[:6] and abs(rawbar[6] - baobar[6]) <= 0.501
            if iid == FORWARD_CONTROL:
                assert baobar[:8] == prices["baostock_etf_daily", iid, d, "qfq"][:8]
            checks.append(dict(day=d, raw_receipt=rawbar[-1], bao_receipt=baobar[-1], ohlc_share_volume_identical=True,
                               turnover_difference_cny=rawbar[6] - baobar[6]))
        evidence_by_code[iid] = dict(native=native, factor_date=timeline[-1][0],
                                     factor=[str(x) for x in timeline[-1][1:]], checks=checks,
                                     originals=[dict(receipt=str(a), receipt_sha256=lake.digest(a), raw=str(b),
                                                     raw_sha256=lake.digest(b)) for a, b in source_pairs])
    lane.add("cn", "data_source_registry", (
        FORWARD_TAG, "Sina Finance", "ETF daily trade history and published forward-adjustment factors", FORWARD_METHOD,
        ("Forward-adjusted daily ETF prices for verified neutral-factor intervals. Original raw volumes and turnover "
         "retain their units."), "receipt_verified"))
    for iid in FORWARD_TARGETS:
        calculation = note(lane, root, iid.rsplit(":", 1)[1] + "-calculation.json", dict(
            instrument=iid, days=days, adjustment="qfq", method=FORWARD_METHOD, as_of=days[-1],
            source=evidence_by_code[iid], independent_control=evidence_by_code[FORWARD_CONTROL],
            validation="Native forward factors f=1 and s=1 with u=0 apply to the requested date; matching dated raw "
                       "OHLCV, native prior close and two independent BaoStock corporate-action lookups.", utc=now()))
        receipt = Path(se[iid]["receipt"])
        # The derived record becomes available when it is calculated: the calculation note's clock.
        clock = read(calculation)["utc"]
        rid = _source(lane, "cn", FORWARD_TAG, "data_providers_derived", receipt, calculation,
                      "offline/sina-etf-daily-and-qfq-factors", clock, dict(
                          dataset="cn_equity_daily", instrument_id=iid, method_id=FORWARD_METHOD,
                          native=symbols.for_source(iid, "sina_etf_daily"), dates=days, adjustment="qfq", as_of=days[-1]))
        for d in days:
            vals = prices["sina_etf_daily", iid, d, "raw"]
            lane.add("cn", "equity_daily", (FORWARD_TAG, iid.split(":")[1], iid, iid.rsplit(":", 1)[1], "ETF", d, "qfq",
                                            *vals[:8], None, clock, rid))
    lane.outputs["status.json"] = dict(pin=release, day_basis=days[-1], qualified={s: days for s in FORWARD_TARGETS},
                                       method=FORWARD_METHOD, raw_volume_source="sina_etf_daily",
                                       neutral_factor_and_independent_checks=evidence_by_code, utc=now())
    return lane


# --------------------------------------------------------------------------- acquisition

def _claim_put(path, obj):
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("x") as handle:
        json.dump(obj, handle, default=str, indent=2)


def _retain(client, method, url, raw, *, params=None, data=None, headers=None, timeout=(8, 45)):
    """Issue one request without redirects or retries and stream its body into ``raw``."""
    reply = client.request(method, url, params=params, data=data, headers=headers or {}, timeout=timeout,
                           allow_redirects=False, stream=True)
    with reply:
        meta = dict(http_status=reply.status_code, source_date_header=reply.headers.get("Date"),
                    last_modified=reply.headers.get("Last-Modified"))
        with raw.open("xb") as handle:
            for chunk in reply.iter_content(65536):
                handle.write(chunk)
                if handle.tell() > MAX_BYTES:
                    raise ValueError("Maximum retained report size")
    return meta


def fetch_once(client, folder, endpoint, params, *, claim, key, request_extra=None, method="GET", referer=None,
               day=None):
    """Request one dated report exactly once under ``claim``; retain the body even on failure.

    An existing result is returned unchanged; an existing request, folder or claim without a
    result is ``protected_existing_request`` (an uncertain attempt that is never replayed).
    """
    import requests
    folder = Path(folder)
    result_path, intent = folder / "result.json", folder / "request.json"
    if result_path.is_file():
        result = read(result_path)
        assert result["endpoint"] == endpoint and result["parameters"] == params
        return result
    if intent.exists() or Path(claim).exists():
        return dict(state="protected_existing_request", semantic_claim=str(claim))
    folder.mkdir(parents=True, exist_ok=True)
    request = dict(day=day, endpoint=endpoint, parameters=params, semantic_key=key, semantic_claim=str(claim),
                   requested_utc=now(), retries=0, **(request_extra or {}))
    _claim_put(Path(claim), dict(request, request_path=str(intent)))
    save(intent, request)
    raw = folder / "response.dat"
    result = dict(request, state="protected_transport_failure")
    try:
        result.update(_retain(client, method, endpoint, raw, params=params if method == "GET" else None,
                              data=params if method == "POST" else None,
                              headers={"User-Agent": "Mozilla/5.0", **({"Referer": referer} if referer else {})}))
        result["state"] = "retained_body" if result["http_status"] == 200 else "protected_HTTP_response"
    except (requests.RequestException, OSError, ValueError) as err:
        result["error_type"] = type(err).__name__
    if raw.exists():
        result.update(raw_bytes=raw.stat().st_size, raw_path=str(raw), raw_sha256=lake.digest(raw))
    result["completed"] = result["completed_utc"] = now()
    save(result_path, result)
    return result


def _published(home, release, endpoint, needle):
    with lake.connect_store(home, "cn", backend="parquet", release=release) as db:
        db.execute("SET threads=1")
        return db.execute("SELECT count(*) FROM source_receipts WHERE endpoint=? AND contains(native_parameters,?)",
                          [endpoint, needle]).fetchone()[0] > 0


def acquire_dated_risk(home, root, session, release, venue, *, client):
    """Step ``early``: the session's dated risk report, requested once after the close.

    SSE returns JSON (``empty_no_replay`` when not yet posted). SZSE returns a workbook; a
    non-empty workbook is paired with its dated JSON control page under its own claim.
    """
    session = _day(session)
    ds = str(session)
    home = Path(home)
    folder = _early(root, session, venue)
    if venue == "sse":
        endpoint = SSE_QUERY
        params = dict(isPagination="false", trade_date=session.strftime("%Y%m%d"), sqlId=JSON_QUERY, contractSymbol="")
    else:
        endpoint = SZSE_REPORT
        params = dict(SHOWTYPE="xlsx", CATALOGID="option_hyfxzb", TABKEY="tab1", txtSearchDate=ds)
    key = semantic_key(endpoint, params)
    claim = home / "var" / "locks" / f"{venue}-dated-risk-claims" / f"{key}.json"
    if _published(home, release, endpoint, session.strftime("%Y%m%d") if venue == "sse" else ds):
        return dict(state="previously_covered_or_claimed")
    result = fetch_once(client, folder, endpoint, params, claim=claim, key=key, referer=REFERERS[venue], day=ds)
    if result["state"] != "retained_body":
        return result
    body = (folder / "response.dat").read_bytes()
    if venue == "sse":
        rows = json.loads(body)["result"]
        result.update(http_status=200, state="empty_no_replay" if not rows else "downloaded_validated",
                      native_rows=len(parse_json_report(body, session, "validation")) if rows else 0)
        save(folder / "result.json", result)
        return result
    from zipfile import is_zipfile
    assert is_zipfile(folder / "response.dat")
    result["state"] = "retained_workbook"
    save(folder / "result.json", result)
    parsed = workbook_rows(body)
    if not parsed:
        return dict(result, state="empty_dated_workbook_no_replay")
    url = endpoint + "/data"
    par = dict(SHOWTYPE="JSON", CATALOGID="option_hyfxzb", TABKEY="tab1", txtSearchDate=ds, PAGENO=1, PAGESIZE=2000)
    ckey = semantic_key(url, par)
    control = fetch_once(client, folder / "date-control", url, par, claim=claim.with_name(ckey + ".json"), key=ckey,
                         request_extra=dict(workbook_sha256=result["raw_sha256"]), referer=REFERERS[venue], day=ds)
    if control["state"] == "retained_body":
        page, meta = json_rows((folder / "date-control/response.dat").read_bytes(), ds, 1)
        if page and page == parsed[:len(page)] and int(meta["recordcount"]) == len(parsed):
            control.update(state="downloaded_validated", rows=len(page), recordcount=len(parsed),
                           workbook_sha256=result["raw_sha256"])
            save(folder / "date-control/result.json", control)
    return result


def acquire_publication_control(home, root, session, release, venue, *, client):
    """Step ``control``: an independent dated report; if it is positive, the posted re-request.

    The posted request reuses the early endpoint and parameters but is a new semantic request:
    its claim key embeds the control's raw sha256, so the early key is never reissued.
    """
    session = _day(session)
    ds = str(session)
    home = Path(home)
    early = read(_early(root, session, venue) / "result.json")
    if venue == "sse":
        assert early["state"] == "empty_no_replay"
        url, params = SSE_EXPORT_URL, dict(trade_date=session.strftime("%Y%m%d"), productType="全部")
    else:
        assert early["state"] == "retained_workbook"
        url = early["endpoint"] + "/data"
        params = dict(SHOWTYPE="JSON", CATALOGID="option_hyfxzb", TABKEY="tab1", txtSearchDate=ds, PAGENO=1, PAGESIZE=2000)
    key = semantic_key(url, params)
    claim = home / "var" / "locks" / f"{venue}-dated-risk-claims" / f"{key}.json"
    control = Path(root) / f"{venue}-risk-publication-control"
    signal = fetch_once(client, control, url, params, claim=claim, key=key, referer=REFERERS[venue], day=ds)
    if signal["state"] != "retained_body":
        return signal
    data = (control / "response.dat").read_bytes()
    try:
        positive = bool(parse_export(data, session, "validation")) if venue == "sse" else bool(json_rows(data, ds, 1)[0])
    except (KeyError, ValueError, AssertionError):
        positive = False
    if not positive:
        return dict(signal, state="no_posted_dated_rows_in_independent_report")
    endpoint, opts = early["endpoint"], early["parameters"]
    pkey = posted_key(endpoint, opts, signal["raw_sha256"])
    return fetch_once(client, _early(root, session, venue, posted=True), endpoint, opts,
                      claim=claim.with_name(pkey + ".json"), key=pkey, referer=REFERERS[venue], day=ds,
                      request_extra=dict(previous_receipt=early["raw_path"], previous_raw_sha256=early["raw_sha256"],
                                         publication_signal=signal["raw_path"],
                                         publication_signal_sha256=signal["raw_sha256"]))


def acquire_latest_issue(home, root, session, venue, *, client, clock=None):
    """Step ``watch``: one observation of the exchange's mutable latest issue per hour bucket."""
    import requests
    session = _day(session)
    clock = clock or datetime.now(UTC)
    bucket = clock.strftime("%Y%m%dT%H")
    if venue == "sse":
        endpoint = SSE_QUERY
        fields = dict(isPagination="false", trade_date="", sqlId=JSON_QUERY, contractSymbol="")
    else:
        endpoint = SZSE_MIRROR + "/data"
        fields = dict(SHOWTYPE="JSON", CATALOGID="option_hyfxzb", TABKEY="tab1", PAGENO=1, PAGESIZE=2000)
    directory = Path(root) / "mainland-official-alternatives" / f"etf-latest-{venue}-{bucket}"
    proof, req, raw = directory / "result.json", directory / "request.json", directory / "response.dat"
    if proof.exists():
        return read(proof)
    claims = Path(home) / "var" / "locks" / f"etf-{session:%b%d}-latest-issue-checks".lower() / bucket
    claim = claims / (issue_key(endpoint, fields) + ".json")
    if claim.exists() or req.exists():
        return dict(state="previously_claimed", claim=str(claim))
    directory.mkdir(parents=True, exist_ok=True)
    rec = dict(method="GET", endpoint=endpoint, parameters=fields, requested=now(), retries=0, request_path=str(req),
               body_format="form")
    _claim_put(claim, rec)
    save(req, rec)
    info = dict(rec, state="transport_incomplete")
    try:
        meta = _retain(client, "GET", endpoint, raw, params=fields,
                       headers={"User-Agent": "Mozilla/5.0", "Referer": REFERERS[venue]})
        info.update(http_status=meta["http_status"], source_date_header=meta["source_date_header"])
        info["state"] = "retained_original" if meta["http_status"] == 200 else "protected_HTTP_response"
    except (requests.RequestException, ValueError, OSError) as err:
        info["error_type"] = type(err).__name__
    if raw.exists():
        info.update(raw_path=str(raw), raw_bytes=raw.stat().st_size, raw_sha256=lake.digest(raw))
    info["received_at"] = now()
    save(proof, info)
    return info


def acquire_szse_posted(home, root, session, signal, *, client, name=None, endpoint=SZSE_MIRROR,
                        previous_control=None, previous_workbook=None):
    """Step ``issue`` (SZSE): dated JSON control, then the dated workbook, under the issue signal."""
    session = _day(session)
    ds = str(session)
    sig = read(Path(signal))
    edition, observed, _, data = issue_edition("szse", Path(sig["raw_path"]).read_bytes())
    if not observed or min(observed) < ds or not data:
        return dict(state="date_not_posted", reported_dates=sorted(observed))
    name = name or issue_lane("szse", edition)
    folder = Path(root) / name / "originals" / ds / "szse-risk"
    claims = Path(home) / "var" / "locks" / "szse-dated-risk-claims"
    params = dict(SHOWTYPE="JSON", CATALOGID="option_hyfxzb", TABKEY="tab1", txtSearchDate=ds, PAGENO=1, PAGESIZE=2000)
    extra = dict(publication_signal=sig["raw_path"], publication_signal_sha256=sig["raw_sha256"])
    key = posted_key(endpoint + "/data", params, sig["raw_sha256"])
    previous = {}
    if previous_control:
        old = read(Path(previous_control))
        previous = dict(previous_receipt=old["raw_path"], previous_raw_sha256=old["raw_sha256"])
    ctrl = fetch_once(client, folder / "date-control", endpoint + "/data", params, claim=claims / f"{key}.json",
                      key=key, referer=REFERERS["szse"], day=ds, request_extra=dict(previous, **extra))
    if ctrl["state"] != "retained_body":
        return ctrl
    wparams = dict(SHOWTYPE="xlsx", CATALOGID="option_hyfxzb", TABKEY="tab1", txtSearchDate=ds)
    wkey = posted_key(endpoint, wparams, sig["raw_sha256"])
    previous = {}
    if previous_workbook:
        old = read(Path(previous_workbook))
        previous = dict(previous_receipt=old["raw_path"], previous_raw_sha256=old["raw_sha256"])
    return fetch_once(client, folder, endpoint, wparams, claim=claims / f"{wkey}.json", key=wkey,
                      referer=REFERERS["szse"], day=ds, request_extra=dict(previous, **extra))


def acquire_sse_products(home, root, session, signal, selector, products, *, client):
    """Step ``issue`` (SSE): dated per-product queries for products absent from the latest issue."""
    session = _day(session)
    sig = read(Path(signal))
    edition, _, _, _ = issue_edition("sse", Path(sig["raw_path"]).read_bytes())
    links = sse_product_links(selector)
    claims = Path(home) / "var" / "locks" / "sse-dated-risk-claims"
    results = {}
    for sec in products:
        params = dict(isPagination="false", trade_date=session.strftime("%Y%m%d"), sqlId=JSON_QUERY,
                      contractSymbol=links[sec])
        key = posted_key(SSE_QUERY, params, sig["raw_sha256"])
        results[sec] = fetch_once(client, Path(root) / issue_lane("sse", edition) / str(session) / sec, SSE_QUERY, params,
                                  claim=claims / f"{key}.json", key=key, referer=REFERERS["sse"], day=str(session),
                                  request_extra=dict(publication_signal=sig["raw_path"],
                                                     publication_signal_sha256=sig["raw_sha256"]))
        if results[sec].get("http_status") in (403, 429):
            break
    return results


def acquire_sina_cash(home, root, session, *, client, name="sina-posted-etf-cash", conditions=None):
    """Sina native closing quotes and per-ETF daily history; each receipt written before its request.

    ``conditions`` maps native -> If-Modified-Since for a posted re-request of a history file
    whose earlier same-session response did not yet contain the session.
    """
    import requests
    folder = Path(root) / name
    folder.mkdir(parents=True, exist_ok=True)
    natives = sorted(symbols.for_source(iid, "sina_etf_daily") for iid in ETFS)
    headers = {"Referer": "https://finance.sina.com.cn/", "User-Agent": "Mozilla/5.0"}
    targets = [("native-closing-quotes", SINA_QUOTE_URL + ",".join(natives), {})]
    targets += [(n, SINA_HISTORY_URL.format(native=n),
                 {"If-Modified-Since": conditions[n]} if conditions and n in conditions else {}) for n in natives]
    out = {}
    for label, url, extra in targets:
        receipt, raw = folder / (label + ".json"), folder / (label + ".body")
        if receipt.exists():
            out[label] = read(receipt)
            continue
        record = dict(url=url, status="requested", requested_at=now())
        save(receipt, record)
        try:
            meta = _retain(client, "GET", url, raw, headers={**headers, **extra}, timeout=(8, 30))
            record.update(status="downloaded" if meta["http_status"] == 200 else "http_status",
                          http_status=meta["http_status"])
        except (requests.RequestException, OSError, ValueError) as err:
            record.update(status="failed_or_uncertain_no_replay", error_type=type(err).__name__)
        if raw.exists():
            record.update(raw_sha256=lake.digest(raw), bytes=raw.stat().st_size)
        record["received_at"] = now()
        save(receipt, record)
        out[label] = record
        if record.get("http_status") in (403, 429):
            break
    return out


def acquire_baostock(root, session, *, client, name, requests_):
    """Capture BaoStock calls through ``client`` (an object with ``call(method, **params)`` returning
    ``(raw_frame_bytes, fields, rows, error_code)``). ``requests_`` is ``[(key, method, params)]``.
    Each receipt is written before the call and the raw frame is retained on every outcome."""
    folder = Path(root) / name
    folder.mkdir(parents=True, exist_ok=True)
    outcomes = {}
    for key, method, params in requests_:
        receipt = folder / (key + ".json")
        if receipt.exists():
            outcomes[key] = read(receipt).get("provider_code")
            continue
        record = dict(url=BAOSTOCK_URL, request=key, started_at=now(), state="requested", parameters=params)
        save(receipt, record)
        try:
            raw, fields, rows, code = client.call(method, **params)
        except (OSError, ValueError) as err:
            record.update(state="failed_or_uncertain_no_replay", error_type=type(err).__name__, finished_at=now())
            save(receipt, record)
            outcomes[key] = None
            break
        body = receipt.with_suffix(".body")
        body.write_bytes(raw)
        record.update(state="sdk_returned", provider_code=code, finished_at=now(), bytes=len(raw), sha256=lake.digest(body))
        if code == "0":
            save(receipt.with_name(key + ".sdk.json"), dict(fields=fields, rows=rows))
        save(receipt, record)
        outcomes[key] = code
        if code != "0":
            break
    return outcomes


def baostock_requests(session, kind):
    """The BaoStock calls of one lane: ``stocks``, ``etfs``, ``indices`` or ``factors``."""
    ds = str(_day(session))
    if kind == "stocks":
        return [(ds, "query_daily_history_k_AStock", {"date": ds})]
    if kind == "etfs":
        return [(adj + "-" + symbols.for_source(iid, "baostock_etf_daily").replace(".", "-"), "query_history_k_data_plus",
                 dict(code=symbols.for_source(iid, "baostock_etf_daily"), fields=BAOSTOCK_FIELDS, start_date=ds,
                      end_date=ds, frequency="d", adjustflag=flag)) for iid in sorted(ETFS)
                for adj, flag in (("raw", "3"), ("qfq", "2"))]
    if kind == "indices":
        return [("raw-" + symbols.for_source(f"CN:SSE:INDEX:{c}", "baostock_index_daily").replace(".", "-"),
                 "query_history_k_data_plus", dict(code=symbols.for_source(f"CN:SSE:INDEX:{c}", "baostock_index_daily"),
                                                   fields=BAOSTOCK_FIELDS, start_date=ds, end_date=ds, frequency="d",
                                                   adjustflag="3")) for c in INDICES]
    if kind == "factors":
        start = str(_day(session).replace(day=1))
        return [(ds, "query_daily_adjust_factor", {"date": ds})] + [
            (symbols.for_source(i, "baostock_etf_daily").replace(".", "-"), "query_adjust_factor",
             dict(code=symbols.for_source(i, "baostock_etf_daily"), start_date=start, end_date=ds))
            for i in (FORWARD_CONTROL, FORWARD_TARGETS[1], FORWARD_TARGETS[0])]
    raise ValueError(kind)
