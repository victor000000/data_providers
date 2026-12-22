"""Dalian Commodity Exchange (DCE) daily close: Sina receipts, futures closes and registered IV.

Lanes (session folder ``market-catchup-cn-YYYYMMDD``; names kept for the screener's readers):

``dce``                              per-contract Sina option daylines for the session roster
``dce-futures``                      per-contract Sina daily futures files (``type=YYYY_MM_DD``)
``screener-iv-dce-fixed``            fixed-grid sampled method (CS, J, JD, JM, L, LG, LH, P, V)
``screener-iv-dce-adaptive``         legacy solver (A, B, C, M, Y), retained-close (EB, EG, I, PG,
                                     PP) and the sampled three-strike BZ selection
``screener-iv-dce-extended``         the adaptive selection for products held on missing strikes
``dce-postclose-futures``            later daily-file editions bound to a dated closing quote, for
                                     the futures inputs the held products still lack
``screener-iv-dce-posted``           the adaptive selection for products held on those inputs
``dce-postclose-remaining-futures``  later editions for the other unreported contracts

Each lane has a pure ``stage_*``/``derive_*`` function over retained receipts that returns a
``stage.Lane`` (the caller writes it), and network work lives in explicit ``acquire_*``
functions with an injectable HTTP client. Derived IV lanes keep their derivation bundle
(``selection.json``) and plan as receipts: they are written once, and a later run recomputes
them and must match the retained content before the retained bytes are indexed again.

Session roster rule (replaces the hard-coded November 20 plan files):
    The option roster for session S is the roster the parent release's DCE lane was acquired
    against: the run folder whose ``final-verified-delivery.json`` names the parent release
    states its rosters in ``dce/plan.json['source_rosters']``. Every roster item with an
    expiry on or after S whose expiry the parent release corroborates (``sina_all_strikes``
    expiry evidence for the same contract and expiry) is eligible; contracts that already
    have published bars for S, a global claim or a lane folder are excluded. A roster plan
    with ``months`` supplies the option-chain receipts, month grids and main-series products
    of the adaptive methods; the roster without ``months`` is the fixed sampled grid. When no
    roster series is unexpired, every product is held with ``roster_series_expired`` until a
    new chain/grid roster is stated: ``dce-option-rosters/<YYYYMMDD>.json`` in the maintenance
    folder names the rosters that replace the parent's from its ``effective_from`` session on.
    State it before the roster expiry; the sampled method needs at least 7 days to expiry.

Futures roster rule (replaces the hard-coded November 19 listing and 2612..2712 window):
    The outright DCE contracts listed by the parent release's latest complete exchange
    listing (``steelhome_dce_futures_daily``) before S whose delivery month lies between the
    session month and twelve months later, interleaved across products.
"""
import json
import math
import re
from collections import Counter, defaultdict
from datetime import UTC, date, datetime, timedelta
from hashlib import sha256
from itertools import pairwise, zip_longest
from pathlib import Path

import requests

from data_providers import lake
from data_providers.compute.bs import bs_price, implied_vol_batch
from data_providers.jobs.history.cn_iv.solve import CN_RATE, solve_month, wanted_strikes
from data_providers.jobs.history.maintain_cn_futures import daily_rows
from data_providers.jobs.history.maintain_cn_option_history import option_rows

from .run import locked, now, read, save
from .stage import Lane

OPTION_ENDPOINT = ("https://stock.finance.sina.com.cn/futures/api/jsonp.php/var%20_option_daily="
                   "/FutureOptionAllService.getOptionDayline")
FUTURES_ENDPOINT = ("https://stock2.finance.sina.com.cn/futures/api/jsonp.php/var%20_daily="
                    "/InnerFuturesNewService.getDailyKLine")
QUOTES_ENDPOINT = "https://hq.sinajs.cn/list="
DERIVED_ENDPOINT = "offline/retained-native-Sina-DCE-option-history"
HEADERS = {"User-Agent": "Mozilla/5.0", "Referer": "https://stock.finance.sina.com.cn/"}
QUOTE_HEADERS = {"User-Agent": "Mozilla/5.0", "Referer": "https://finance.sina.com.cn/"}
CODE = re.compile(r"([a-z]+\d{4})([CP])(\d+(?:\.\d+)?)$")
BARS = "sina_all_strikes"
LISTING = "steelhome_dce_futures_daily"

# Registered method families (history.data_source_registry), not session facts.
LEGACY = ("A", "B", "C", "M", "Y")
PRECISE = ("EB", "EG", "I", "PG", "PP")
SAMPLED_IV = "sina_dce_sampled_history_black76_atm_v1"
SAMPLED_METHOD = "sampled_traded_close_parity_black76_calendar_expiry_r02_v1"
RETAINED_IV = "cn_retained_sina_black76_atm_v1"
RETAINED_METHOD = "black76_parity_atm_traded_pair_most_active_75d_month_all_retained_strikes_v1"
SAMPLED_QUALITY = "raw_checksum_verified_sampled_close_american_black76_approximation"
DERIVED_QUALITY = "derived_from_checksum_verified_retained_sina_inputs"
REGISTERED = ("A", "B", "BZ", "C", "CS", "EB", "EG", "I", "J", "JD", "JM", "L", "LG", "LH", "M",
              "P", "PG", "PP", "V", "Y")
EXPIRY_METHODS = ("matching_series_expiry_notices", "series_expiry_notice_and_calendar")
UNAVAILABLE = "native_actual_month_or_main_close_unavailable"
LANES = ("dce", "dce-futures", "screener-iv-dce-fixed", "screener-iv-dce-adaptive",
         "screener-iv-dce-extended", "dce-postclose-futures", "screener-iv-dce-posted",
         "dce-postclose-remaining-futures")
OPTION_CLAIMS = ("var", "locks", "sina-option-refresh-claims")
OPTION_LOCK = ("var", "locks", "sina-option-refresh-acquisition.lock")
FUTURES_LOCK = ("var", "locks", "sina-dated-futures-acquisition.lock")


# --------------------------------------------------------------------------- helpers

def _day(session):
    return date.fromisoformat(str(session))


def _key(session):
    return f"{_day(session):%Y_%m_%d}"


def option_url(symbol):
    return requests.Request("GET", OPTION_ENDPOINT, params={"symbol": symbol}).prepare().url


def option_key(url, session):
    """The established per-session claim key for one option dayline request."""
    return sha256(json.dumps([url, str(session)]).encode()).hexdigest()


def option_bars(raw):
    """Parse a retained ``var _option_daily=(...)`` JSONP body."""
    text = Path(raw).read_bytes().decode("utf-8")
    prefix, payload = text.split("var _option_daily=(", 1)
    assert all(not line.strip() or line.lstrip().startswith("/*") for line in prefix.splitlines())
    assert ");" in payload
    result = json.loads(payload.split(");", 1)[0])
    assert result is None or isinstance(result, list)
    return result or []


def futures_bars(raw):
    """Parse a retained ``var _daily=(...)`` JSONP futures body."""
    text = Path(raw).read_bytes().decode("utf-8")
    return json.loads(text.split("=(", 1)[1].split(");", 1)[0])


def legacy_source(product):
    return f"akshare_{product.lower()}_solver" if product in LEGACY else RETAINED_IV


def legacy_method(product):
    return f"legacy_recorded/{legacy_source(product)}" if product in LEGACY else RETAINED_METHOD


def _normal(obj):
    return json.loads(json.dumps(obj, default=str))


def _keep(path, obj, *, ignore=("utc",), unordered=()):
    """Write a derivation receipt once; afterwards the recomputed content must match it."""
    path = Path(path)
    if not path.is_file():
        path.parent.mkdir(parents=True, exist_ok=True)
        save(path, obj)
        return path
    old, new = read(path), _normal(obj)
    for name in ignore:
        old.pop(name, None)
        new.pop(name, None)
    for name in unordered:
        old[name] = sorted(map(json.dumps, old.get(name, [])))
        new[name] = sorted(map(json.dumps, new.get(name, [])))
    if old != new:
        raise ValueError(f"Retained derivation receipt {path} differs from the recomputed content")
    return path


def _option(lane, bar, rid, proof):
    """Stage one option bar plus its expiry evidence (port of the stage ``option`` helper)."""
    tag, code, under, expiry, k, side, d, o, h, l, c, vol, vwap, v, p, oi, settle, iv, delta = bar
    assert side in ("C", "P") and k > 0
    assert all(x is None or math.isfinite(x) and x >= 0 for x in (o, h, l, c, vol, oi, settle))
    assert h is None or l is None or h >= l
    lane.add("cn", "option_bars", bar)
    assert expiry and expiry >= d
    es, rd, er, cd, cr, method = proof
    lane.add("cn", "option_bar_expiry_evidence", (tag, code, d, v, p, k, side, expiry, es, rd, er, cd, cr, method))
    if settle is not None and settle > 0:
        lane.add("cn", "option_session_settlements",
                 (tag, v, p, code, under, d, k, side, expiry, settle, None, rid, er, None))


def _futbar(lane, bar, rid, field="s"):
    venue, p, contract, d, o, hi, lo, close, settle, v, oi, tag = bar
    assert all(x is None or math.isfinite(x) and x >= 0 for x in (o, hi, lo, close, settle, v, oi))
    assert hi is None or lo is None or hi >= lo
    lane.add("cn", "futures_daily", bar)
    lane.add("cn", "futures_daily_observations", (*bar, rid, None, "raw_checksum_verified"))
    if settle and settle > 0:
        lane.add("cn", "futures_session_settlements", (venue, p, contract, d, tag, settle, field, rid, None))


def _connect(home, release):
    db = lake.connect_store(home, "cn", backend="parquet", release=release)
    return db


def _expiry_terms(db, *, contracts=None, expiries=None):
    """Latest ``sina_all_strikes`` expiry evidence per DCE contract in the parent release."""
    where, args = [], []
    if contracts is not None:
        where.append("contract=ANY(?)")
        args.append(sorted(contracts))
    if expiries is not None:
        where.append("expiry=ANY(?)")
        args.append(sorted(expiries))
    rows = db.execute("SELECT contract,expiry,expiry_source,report_day,expiry_receipt_id,"
                      "corroborating_report_day,corroborating_receipt_id,evidence_method "
                      "FROM option_bar_expiry_evidence WHERE venue='DCE' AND source='sina_all_strikes' "
                      + "".join(" AND " + w for w in where)
                      + " QUALIFY row_number() OVER(PARTITION BY contract ORDER BY report_day DESC,day DESC)=1",
                      args).fetchall()
    return {r[0]: tuple(r[1:]) for r in rows}


def _option_receipt(home, item):
    """Return (receipt path, receipt, raw) for a retained option capture found through its claim."""
    claim = Path(home).joinpath(*OPTION_CLAIMS) / (item["key"] + ".json")
    if not claim.exists():
        return None
    note = Path(read(claim)["receipt_path"])
    if not note.is_file():
        return None
    rec = read(note)
    if rec["status"] != "retained":
        return note, rec, None
    raw = Path(rec["raw_path"])
    assert lake.digest(raw) == rec["raw_sha256"] and rec["url"] == item["url"]
    return note, rec, raw


def _future_note(path):
    rec = read(path)
    if rec["status"] != "retained":
        return rec, None
    raw = Path(rec["raw_path"])
    assert lake.digest(raw) == rec["raw_sha256"]
    return rec, raw


# --------------------------------------------------------------------------- rosters

def parent_run(home, release):
    """The CN run folder whose certified delivery produced ``release`` or its latest CN ancestor.

    Other deliveries (US closes, trading logs) publish between CN sessions; they do not
    change the CN rosters, so the walk follows release parents to the last CN delivery.
    """
    base = Path(home) / "var" / "maintenance"
    delivered = {}
    records = [*base.glob("market-catchup-cn-*/final-verified-delivery.json"),  # earlier runs
               *base.glob("market-catchup-cn-*/verified-delivery.json")]
    for p in sorted(records):
        folders = delivered.setdefault(read(p).get("release"), [])
        if p.parent not in folders:
            folders.append(p.parent)
    current = release
    while current is not None:
        hits = delivered.get(current, [])
        if len(hits) > 1:
            raise LookupError(f"Several CN run folders delivered release {current}: {hits}")
        if hits:
            return hits[0]
        try:
            current = lake.Release(home, current).manifest.get("parent")
        except FileNotFoundError:
            break
    raise LookupError(f"No CN run folder delivered release {release} or any ancestor")


def stated_rosters(home, session, release):
    """The newest roster statement effective for ``session``, else the parent run's rosters."""
    folder = Path(home) / "var" / "maintenance" / "dce-option-rosters"
    statements = [read(p) for p in sorted(folder.glob("*.json"))]
    effective = [s for s in statements if s["effective_from"] <= str(session)]
    if effective:
        return max(effective, key=lambda s: s["effective_from"])["source_rosters"]
    return read(parent_run(home, release) / "dce" / "plan.json")["source_rosters"]


def roster(home, session, release):
    """Derive the session's option roster from the newest statement or the parent's DCE rosters."""
    session = _day(session)
    base = Path(home) / "var" / "maintenance"
    stated = stated_rosters(home, session, release)
    items, fixed, months, chains, mains, fixed_path, months_path = {}, [], {}, {}, [], None, None
    for name in stated:
        path = base / name / "plan.json"
        plan = read(path)
        for item in plan["items"]:
            if item["expiry"] < str(session):
                continue
            assert item["url"] == option_url(item["symbol"]) and item["endpoint"] == OPTION_ENDPOINT
            if item["symbol"] in items:
                assert items[item["symbol"]]["expiry"] == item["expiry"]
            items[item["symbol"]] = item
        if "months" in plan:
            assert months_path is None, "one roster states the adaptive months"
            months_path = path
            months = {s: v for s, v in plan["months"].items() if v["expiry"] >= str(session)}
            chains = {s: plan["chains"][s] for s in plan["chains"] if s in months}
            mains = sorted(plan["main_series"])
        else:
            assert fixed_path is None, "one roster states the fixed sampled grid"
            fixed_path = path
            fixed = [i for i in plan["items"] if i["expiry"] >= str(session)]
    return dict(source_rosters=list(stated), items=items, fixed=fixed, fixed_path=fixed_path,
                months=months, chains=chains, main_series=mains, months_path=months_path)


def plan_options(home, root, session, release, *, check_claims=True):
    """Build (or verify) ``dce/plan.json``: the roster contracts to request for the session."""
    session = _day(session)
    home, root = Path(home), Path(root)
    out = root / "dce"
    ros = roster(home, session, release)
    names = list(ros["items"])
    with _connect(home, release) as db:
        evidence = db.execute("""SELECT contract,expiry::VARCHAR,min(venue) FROM option_bar_expiry_evidence
            WHERE venue='DCE' AND source='sina_all_strikes' AND contract=ANY(?) AND expiry>=?
            GROUP BY 1,2""", [names, session]).fetchall()
        published = db.execute("""SELECT DISTINCT contract FROM option_bars WHERE venue='DCE'
            AND source='sina_all_strikes' AND contract=ANY(?) AND day=?""", [names, session]).fetchall()
    terms = {s for s, e, _ in evidence if e == ros["items"][s]["expiry"]}
    protected = {s for s, in published}
    items = []
    for s in sorted(terms - protected):
        item = dict(ros["items"][s])
        item["key"] = option_key(item["url"], session)
        if check_claims and ((home.joinpath(*OPTION_CLAIMS) / (item["key"] + ".json")).exists()
                             or (out / s).exists()):
            continue
        items.append(item)
    return dict(release=release, target=str(session), days=[str(session)], items=items,
                source_rosters=ros["source_rosters"], missing_prior_terms=sorted(set(names) - terms),
                protected=sorted(protected))


def plan_futures(home, root, session, release):
    """Build the ``dce-futures`` plan from the parent release's latest complete DCE listing."""
    session = _day(session)
    first = f"{session:%y%m}"
    last = f"{session.year % 100 + 1:02d}{session.month:02d}"
    with _connect(home, release) as db:
        anchor, = db.execute(f"SELECT max(day) FROM futures_daily WHERE venue='DCE' AND source='{LISTING}' "
                             "AND day<?", [session]).fetchone()
        if anchor is None:
            raise LookupError("The parent release holds no complete DCE listing before the session")
        listed = db.execute(f"""SELECT product,contract FROM futures_daily WHERE venue='DCE' AND day=?
             AND source='{LISTING}' AND regexp_full_match(contract,product || '[0-9]{{4}}')
             AND right(contract,4) BETWEEN ? AND ? ORDER BY product,contract""", [anchor, first, last]).fetchall()
        known = {c for c, in db.execute("SELECT DISTINCT contract FROM futures_daily WHERE venue='DCE' AND day=?",
                                         [session]).fetchall()}
    historical = {}
    for folder in sorted((Path(home) / "var" / "maintenance").glob("dce-*")):
        for directory in (folder / "native", folder / "futures", folder / "native-futures", folder):
            if not directory.is_dir():
                continue
            for proof in directory.glob("*.request.json"):
                r = read(proof)
                fields = r.get("params") or {}
                if r.get("endpoint") == FUTURES_ENDPOINT and fields.get("type") == _key(session):
                    historical[fields["symbol"]] = str(proof)
    pool = defaultdict(list)
    for product, contract in listed:
        if contract not in known and contract not in historical:
            pool[product].append(contract)
    ordered = [c for pack in zip_longest(*pool.values()) for c in pack if c]
    return dict(release=release, prior=str(anchor), target=str(session), days=[str(session)],
                eligible=ordered, prior_requests=historical, known=sorted(known))


# --------------------------------------------------------------------------- acquisition

def _client(client):
    if client is not None:
        return client
    session = requests.Session()
    session.trust_env = False
    return session


def acquire_options(home, root, session, items, folder, *, client=None):
    """Request each option dayline once; ``receipt.json`` (request) precedes the call.

    An existing global claim, lane folder or receipt protects the key. The raw body and the
    final receipt (with sha256) are retained on failure; 403/429 or three consecutive
    failures stop the remaining requests, which stay unissued.
    """
    home, folder, session = Path(home), Path(folder), _day(session)
    claims = home.joinpath(*OPTION_CLAIMS)
    claims.mkdir(parents=True, exist_ok=True)
    folder.mkdir(parents=True, exist_ok=True)
    results, errors = {}, 0
    with locked(home.joinpath(*OPTION_LOCK)):
        http = _client(client)
        for item in items:
            claim = claims / (item["key"] + ".json")
            out = folder / item["symbol"]
            if claim.exists() or out.exists():
                results[item["symbol"]] = "protected"
                continue
            out.mkdir()
            path = out / "receipt.json"
            record = dict(item, target_session=str(session), started_utc=now(), status="in_flight")
            save(path, record)
            with claim.open("x") as handle:
                json.dump({"receipt_path": str(path)}, handle)
            try:
                reply = http.get(item["url"], timeout=(8, 25), allow_redirects=False, headers=HEADERS)
                record["http_status"] = reply.status_code
                raw = out / "response.dat"
                with raw.open("xb") as stream:
                    stream.write(reply.content)
                record.update(raw_path=str(raw), raw_sha256=lake.digest(raw), status="http_failure")
                if reply.status_code == 200:
                    bars = option_bars(raw)
                    record.update(status="retained", rows=len(bars),
                                  latest=max((r["d"] for r in bars), default=None))
            except (requests.RequestException, AssertionError, UnicodeError, KeyError, ValueError) as exc:
                record.update(status="failed", error_type=type(exc).__name__)
            record["finished_utc"] = now()
            save(path, record)
            results[item["symbol"]] = record["status"]
            errors = 0 if record["status"] == "retained" else errors + 1
            if record.get("http_status") in (403, 429) or errors >= 3:
                break
    return results


def acquire_future(path, endpoint, params, session, *, client):
    """One Sina daily futures request: ``<code>.request.json`` first, then ``.raw`` and ``<code>.json``."""
    path = Path(path)
    raw = path.with_suffix(".raw")
    request = path.with_suffix(".request.json")
    if path.exists() or raw.exists() or request.exists():
        return dict(status="protected")
    record = dict(endpoint=endpoint, params=params, target=str(session), started=now(),
                  status="in_flight_no_replay")
    save(request, record)
    try:
        reply = client.get(endpoint, params=params, timeout=(8, 25), allow_redirects=False, headers=HEADERS)
        raw.write_bytes(reply.content)
        record.update(http_status=reply.status_code, raw_path=str(raw), raw_sha256=lake.digest(raw), url=reply.url)
        assert reply.status_code == 200
        record["status"] = "retained"
    except (AssertionError, requests.RequestException) as error:
        record.update(status="protected_no_replay", error_type=type(error).__name__)
    record["finished"] = now()
    save(path, record)
    return record


def acquire_futures(home, root, session, release, *, client=None, plan=None):
    """Request the ``dce-futures`` roster once per contract; stop on 403/429 or three failures."""
    home, root, session = Path(home), Path(root), _day(session)
    folder = root / "dce-futures"
    native = folder / "native"
    native.mkdir(parents=True, exist_ok=True)
    outcomes = {}
    with locked(home.joinpath(*FUTURES_LOCK)):
        config = plan or plan_futures(home, root, session, release)
        _keep(folder / "plan.json", config, ignore=())
        http = _client(client)
        for code in config["eligible"]:
            rec = acquire_future(native / f"{code}.json", FUTURES_ENDPOINT,
                                 dict(symbol=code, type=_key(session)), session, client=http)
            outcomes[code] = rec["status"]
            if rec["status"] not in ("retained", "protected"):
                if rec.get("http_status") in (403, 429):
                    break
                if sum(o not in ("retained", "protected") for o in list(outcomes.values())[-3:]) == 3:
                    break
    return outcomes


def acquire_main_series(home, root, session, products=LEGACY, *, client=None):
    """Request the main-series files ``<P>0`` of the legacy solver products for the session."""
    home, root, session = Path(home), Path(root), _day(session)
    folder = root / "screener-iv-dce-adaptive" / "main"
    folder.mkdir(parents=True, exist_ok=True)
    out = {}
    with locked(home.joinpath(*FUTURES_LOCK)):
        http = _client(client)
        for product in sorted(products):
            code = product + "0"
            if (root / "dce-futures" / "native" / f"{code}.json").exists():
                out[code] = "protected"
                continue
            out[code] = acquire_future(folder / f"{code}.json", FUTURES_ENDPOINT,
                                       dict(symbol=code, type=_key(session)), session, client=http)["status"]
    return out


def quote_folder(folder, url):
    return Path(folder) / sha256(url.encode()).hexdigest()[:20]


def quote_batches(codes):
    return [list(codes[i:i + 40]) for i in range(0, len(codes), 40)]


def acquire_quotes(root, session, codes, folder, *, client=None):
    """Request dated Sina ``nf_`` quote batches (40 symbols) once each; stop on 403/429."""
    session = _day(session)
    http = _client(client)
    outcomes = {}
    for names in quote_batches(list(codes)):
        url = QUOTES_ENDPOINT + ",".join("nf_" + c for c in names)
        dest = quote_folder(folder, url)
        dest.mkdir(parents=True, exist_ok=True)
        result, request, raw = dest / "result.json", dest / "request.json", dest / "response.dat"
        if result.exists() or request.exists():
            outcomes[url] = "protected"
            continue
        record = dict(endpoint=url, source_symbols=names, day=str(session), requested=now(), retries=0)
        save(request, record)
        try:
            reply = http.get(url, headers=QUOTE_HEADERS, timeout=(6, 20), allow_redirects=False)
            raw.write_bytes(reply.content)
            record.update(http_status=reply.status_code, raw_sha256=lake.digest(raw), raw_path=str(raw))
        except requests.RequestException as err:
            record["error_type"] = type(err).__name__
        record["completed"] = now()
        save(result, record)
        outcomes[url] = record.get("http_status")
        if record.get("http_status") in (403, 429):
            break
    return outcomes


def dated_quotes(folder, session, codes):
    """Parse retained quote batches into per-symbol dated closing-quote evidence."""
    session = str(_day(session))
    quotations = {}
    for names in quote_batches(list(codes)):
        url = QUOTES_ENDPOINT + ",".join("nf_" + c for c in names)
        dest = quote_folder(folder, url)
        result, raw = dest / "result.json", dest / "response.dat"
        if not result.exists():
            continue
        r = read(result)
        if r.get("http_status") in (403, 429):
            break
        if r.get("http_status") != 200:
            continue
        assert lake.digest(raw) == r["raw_sha256"] and r["source_symbols"] == names
        for code, data in re.findall(r'var hq_str_nf_([A-Za-z0-9]+)="([^"\r\n]*)"', raw.read_bytes().decode("gb18030")):
            assert code in names and code not in quotations
            fields = data.split(",")
            record = dict(receipt=str(result), raw_sha256=r["raw_sha256"], raw=str(raw), field_count=len(fields))
            if len(fields) >= 18 and fields[17] == session and re.fullmatch(r"\d{6}", fields[1]) \
                    and "150000" <= fields[1] < "210000":
                if re.fullmatch(r"\d+(?:\.0+)?", fields[14]):
                    record.update(day=session, time=fields[1], volume=int(float(fields[14])),
                                  close=float(fields[8]) if fields[8] else None)
            quotations[code] = record
    return quotations


def acquire_closing_controls(home, root, session, codes, *, client=None):
    """Publication controls for ``dce-postclose-futures``: one dated quote batch and a HEAD per file."""
    home, root, session = Path(home), Path(root), _day(session)
    base = root / "dce-postclose-futures"
    dest = base / "native-quotes"
    dest.mkdir(parents=True, exist_ok=True)
    http = _client(client)
    with locked(home.joinpath(*FUTURES_LOCK)):
        proof = dest / "result.json"
        endpoint = QUOTES_ENDPOINT + ",".join("nf_" + s for s in codes)
        if proof.exists():
            quotes = read(proof)
        elif (dest / "request.json").exists():
            quotes = dict(state="interrupted_original_request", members={})
        else:
            quotes = dict(endpoint=endpoint, symbols=list(codes), venue="DCE", target=str(session),
                          requested=now(), retries=0)
            save(dest / "request.json", quotes)
            raw = dest / "response.dat"
            try:
                reply = http.get(endpoint, headers=QUOTE_HEADERS, timeout=(6, 18), allow_redirects=False)
                raw.write_bytes(reply.content)
                quotes.update(http_status=reply.status_code, raw_sha256=lake.digest(raw), raw=str(raw))
                members = quote_members(raw, codes) if reply.status_code == 200 else {}
                quotes["state"] = ("dated_native_quotes" if any(str(session) in v["dates"] for v in members.values())
                                   else "no_dated_native_quote")
            except (requests.RequestException, ValueError) as err:
                members = {}
                quotes.update(state="protected_source_error", error=type(err).__name__)
            quotes.update(members=members, finished=now())
            save(proof, quotes)
        heads = {}
        for code in codes:
            h = _head(root, base, session, code, http)
            heads[code] = h["state"]
            if h.get("http_status") in (403, 429):
                break
        save(base / "publication-controls.json",
             dict(quote_state=quotes["state"], heads=heads, members=quotes["members"], utc=now()))
    return quotes, heads


def quote_members(raw, codes):
    members = {}
    for symbol, values in re.findall(r'var hq_str_nf_([A-Z0-9]+)="([^"\r\n]*)"', Path(raw).read_bytes().decode("gb18030")):
        assert symbol in codes and symbol not in members
        row = values.split(",")
        stamps = [v for v in row if re.fullmatch(r"20\d\d-\d\d-\d\d", v)]
        members[symbol] = dict(dates=stamps, time=row[1] if len(row) > 1 else None, fields=len(row))
    return members


def _head(root, base, session, code, http):
    prior, original, raw, last = early_future(root, code)
    folder = base / "daily-headers"
    folder.mkdir(exist_ok=True)
    result = folder / f"{code}.json"
    if result.exists():
        return read(result)
    intent = folder / f"{code}.request.json"
    if intent.exists():
        return dict(state="interrupted_original_request")
    rec = dict(symbol=code, prior_receipt=str(prior), prior_raw_sha256=original["raw_sha256"], prior_last_day=last,
               endpoint=original["url"], requested=now())
    save(intent, rec)
    try:
        r = http.head(original["url"], headers=dict(HEADERS, **{"Accept-Encoding": "identity"}),
                      timeout=(5, 12), allow_redirects=False)
        h = {k.lower(): v for k, v in r.headers.items()
             if k.lower() in ("date", "etag", "last-modified", "content-length", "content-encoding", "content-type")}
        rec.update(http_status=r.status_code, headers=h)
        length = h.get("content-length", "")
        rec["state"] = ("native_length_changed" if r.status_code == 200 and h.get("content-encoding", "identity") == "identity"
                        and length.isdigit() and int(length) > 0 and int(length) != raw.stat().st_size
                        else "no_changed_length_signal")
    except requests.RequestException as err:
        rec.update(state="protected_source_error", error=type(err).__name__)
    rec["finished"] = now()
    save(result, rec)
    return rec


def acquire_closing_editions(home, root, session, *, client=None):
    """Request later editions of the ``dce-postclose-futures`` files once each.

    A later edition of an already-requested key is only requested when the dated closing
    quote (or a changed content length) signals publication; the version claim
    ``<code>-version.json`` binds the request to that signal and is never reissued.
    """
    home, root, session = Path(home), Path(root), _day(session)
    http = _client(client)
    outcomes = {}
    with locked(home.joinpath(*FUTURES_LOCK)):
        base = root / "dce-postclose-futures"
        quotes = read(base / "native-quotes" / "result.json")
        (base / "daily").mkdir(exist_ok=True)
        for code in quotes["symbols"]:
            decision = _closing_decision(root, session, code, quotes)
            if decision is None:
                outcomes[code] = "no_positive_publication_signal"
                continue
            _claim(base / f"{code}-version.json", decision)
            rec = acquire_future(Path(decision["receipt_path"]), decision["native_request"]["endpoint"],
                                 decision["native_request"]["params"], session, client=http)
            outcomes[code] = rec["status"]
            if rec.get("http_status") in (403, 429):
                break
    return outcomes


def acquire_remaining_editions(home, root, session, *, client=None):
    """Dated quotes, then later editions, for contracts still unreported after the closing lane.

    Requires the staged ``dce-postclose-futures`` status. Quote batches are retained under
    ``sina-postclose-contracts/dce-futures-quotes``; an edition is requested only for a
    contract whose dated quote shows positive session volume, bound by ``<code>-version.json``.
    """
    home, root, session = Path(home), Path(root), _day(session)
    http = _client(client)
    dest = root / "dce-postclose-remaining-futures"
    (dest / "native").mkdir(parents=True, exist_ok=True)
    folder = root / "sina-postclose-contracts" / "dce-futures-quotes"
    outcomes = {}
    with locked(home.joinpath(*FUTURES_LOCK)):
        codes = remaining_codes(root)
        acquire_quotes(root, session, codes, folder, client=http)
        signals = dated_quotes(folder, session, codes)
        for code in codes:
            if early_future(root, code)[3] >= str(session):
                # Fetched after later sessions, the file already runs past the session without
                # a row for it: the contract was not reported, and no later edition can add one.
                outcomes[code] = "later_rows_without_session_row"
                continue
            evidence = _remaining_evidence(root, session, code, signals.get(code, {}))
            if evidence is None:
                outcomes[code] = "no_positive_dated_session_quote"
                continue
            _claim(dest / f"{code}-version.json", evidence)
            note = read(Path(evidence["previous"]))
            rec = acquire_future(Path(evidence["receipt_path"]), note["endpoint"], note["params"], session, client=http)
            outcomes[code] = rec["status"]
            if rec.get("http_status") in (403, 429):
                break
    return outcomes


def _claim(path, content):
    if path.exists():
        assert read(path) == _normal(content), f"conflicting version claim {path}"
    else:
        save(path, content)


# --------------------------------------------------------------------------- option lane

def stage_options(home, root, session, release, *, out=None):
    """Stage ``dce``: traded session bars from the retained per-contract option daylines."""
    home, root, session = Path(home), Path(root), _day(session)
    folder = root / "dce"
    plan = read(folder / "plan.json")
    assert plan["target"] == str(session) and plan["days"] == [str(session)]
    lane = Lane(out or root, "dce", release)
    names = [i["symbol"] for i in plan["items"]]
    with _connect(home, release) as db:
        terms = _expiry_terms(db, contracts=names)
    for item in plan["items"]:
        s = item["symbol"]
        p = folder / s / "receipt.json"
        if not p.exists():
            continue
        r = read(p)
        if r["status"] != "retained":
            continue
        raw = Path(r["raw_path"])
        assert lake.digest(raw) == r["raw_sha256"] and r["url"] == item["url"] and r["target_session"] == str(session)
        expiry, *proof = terms[s]
        assert str(expiry) == item["expiry"]
        data = [n for n in option_bars(raw) if n["d"] == str(session)]
        own = []
        for row in option_rows(data, "DCE", item["product"], s, expiry, session):
            _, _, _, ex, k, side, d, o, h, l, c, v, *fields = row
            assert d == session and ex == expiry and (side, k) == (item["side"], item["strike"])
            assert all(math.isfinite(x) and x >= 0 for x in (o, h, l, c, v))
            if not (c > 0 and v > 0):
                continue
            if o == h == l == 0:
                o = h = l = None
            else:
                assert l <= min(o, c) <= max(o, c) <= h
            own.append((*row[:2], s.split(side, 1)[0], ex, k, side, d, o, h, l, c, v, *fields))
        if not own:
            continue
        rid = lane.receipt("cn", datasource_tag=BARS, provider="Sina", receipt_path=p, raw_path=raw,
                           endpoint=item["url"], received_at=r["finished_utc"],
                           parameters=dict(dataset="cn_option_bars", venue="DCE", contract_ids=[s],
                                           days=sorted(str(b[6]) for b in own)))["receipt_id"]
        for bar in own:
            _option(lane, bar, rid, tuple(proof))
    return lane


# --------------------------------------------------------------------------- futures lanes

def stage_futures(home, root, session, release, *, out=None):
    """Stage ``dce-futures``: positive traded session rows from per-contract Sina daily files."""
    root, session = Path(root), _day(session)
    folder = root / "dce-futures"
    plan = read(folder / "plan.json")
    assert plan["target"] == str(session)
    lane = Lane(out or root, "dce-futures", release)
    counts, outcomes = Counter(), {}
    for code in plan["eligible"]:
        product, path = code[:-4], folder / "native" / f"{code}.json"
        if not path.exists():
            if path.with_suffix(".request.json").exists():
                outcomes[code] = "protected_uncertain"
            continue
        rec, raw = _future_note(path)
        outcomes[code] = rec["status"]
        if raw is None:
            continue
        assert rec["params"] == dict(symbol=code, type=_key(session))
        native = futures_bars(raw)
        assert len({r["d"] for r in native}) == len(native)
        sampled = [r for r in native if r["d"] == str(session)]
        data, unknown = [], 0
        for row in daily_rows(sampled, "DCE", product, code):
            _, _, _, ds, o, h, l, c, settle, vol, oi, tag = row
            if c is None or vol is None or vol <= 0 or not all(
                    isinstance(x, (int, float)) and math.isfinite(x) and x > 0 for x in (o, h, l, c)) \
                    or not l <= min(o, c) <= max(o, c) <= h:
                unknown += 1
                continue
            if settle is not None and settle <= 0:
                row = (*row[:8], None, *row[9:])
            data.append(row)
        counts["native_days_seen"] += len(sampled)
        counts["withheld_zero_volume_or_invalid_ohlc"] += unknown
        if not data:
            outcomes[code] = "reported_no_trades" if sampled else "unreported"
            continue
        rid = lane.receipt("cn", datasource_tag="sina_contract", provider="Sina", receipt_path=path, raw_path=raw,
                           endpoint=rec["url"], received_at=rec["finished"],
                           parameters=dict(dataset="cn_daily", venue="DCE", contract_ids=["DCE:" + code],
                                           days=sorted(str(row[3]) for row in data),
                                           source_parameters=rec["params"]))["receipt_id"]
        for row in data:
            _futbar(lane, row, rid)
        outcomes[code] = "validated"
        counts["verified_rows"] += len(data)
    lane.status = dict(release=release, states=outcomes, unissued=sorted(set(plan["eligible"]) - set(outcomes)),
                       counts=counts, utc=now())
    return lane


def early_future(root, code):
    """The early retained daily file of a session: main series in the adaptive lane, else dce-futures."""
    root = Path(root)
    p = root / ("screener-iv-dce-adaptive/main" if re.fullmatch(r"[A-Z]+0", code) else "dce-futures/native") / f"{code}.json"
    old = read(p)
    raw = Path(old["raw_path"])
    assert old["status"] == "retained" and lake.digest(raw) == old["raw_sha256"]
    bars = futures_bars(raw)
    assert len({r["d"] for r in bars}) == len(bars)
    return p, old, raw, max(r["d"] for r in bars)


def closing_codes(root, session, months=None):
    """Futures inputs still missing for products held on an unavailable close after the extended lane.

    For each held product: the main series ``<P>0`` (legacy solver products) and the roster
    series contract, keeping those whose early retained daily file ends before the session.
    """
    root, session = Path(root), _day(session)
    held = [h["product"] for h in read(root / "screener-iv-dce-extended" / "status.json")["held"]
            if h["reason"] == UNAVAILABLE and h["day"] == str(session)]
    series = {v["product"]: s.upper() for s, v in (months or {}).items()}
    codes = []
    for product in held:
        if product not in series:
            continue
        for code in ([product + "0"] if product in LEGACY else []) + [series[product]]:
            try:
                *_, last = early_future(root, code)
            except FileNotFoundError:
                continue
            if last < str(session) and code not in codes:
                codes.append(code)
    return codes


def _closing_decision(root, session, code, quotes):
    prior, old, raw, last = early_future(root, code)
    quote = quotes["members"].get(code, {})
    hdr = root / "dce-postclose-futures" / "daily-headers" / f"{code}.json"
    changed = hdr.exists() and read(hdr)["state"] == "native_length_changed"
    posted = str(session) in quote.get("dates", []) and "150000" <= str(quote.get("time", "")) < "200000"
    if not (posted or changed):
        return None
    return dict(symbol=code, earlier_day=last, prior_raw_sha256=old["raw_sha256"],
                positive_signal_sha256=quotes["raw_sha256"], header_receipt=str(hdr) if hdr.exists() else None,
                native_request=dict(endpoint=old["endpoint"], params=old["params"]),
                receipt_path=str(root / "dce-postclose-futures" / "daily" / f"{code}.json"))


def stage_closing_futures(home, root, session, release, *, out=None):
    """Stage ``dce-postclose-futures``: later editions bound to a dated closing-quote signal."""
    root, session = Path(root), _day(session)
    base = root / "dce-postclose-futures"
    lane = Lane(out or root, base.name, release)
    quotes = read(base / "native-quotes" / "result.json")
    signal = Path(quotes["raw"])
    assert lake.digest(signal) == quotes["raw_sha256"]
    assert quote_members(signal, quotes["symbols"]) == quotes["members"]
    state = {}
    for code in quotes["symbols"]:
        prior, old, raw, last = early_future(root, code)
        assert last < str(session)
        hdr = base / "daily-headers" / f"{code}.json"
        item = dict(previous_receipt=str(prior), previous_raw_sha256=old["raw_sha256"], previous_last_day=last,
                    publication_signal=str(base / "native-quotes/result.json"), signal_sha256=quotes["raw_sha256"],
                    changed_file_size=hdr.exists() and read(hdr)["state"] == "native_length_changed")
        state[code] = item
        decision = _closing_decision(root, session, code, quotes)
        if decision is None:
            item["state"] = "no_positive_publication_signal"
            continue
        claim = base / f"{code}-version.json"
        assert read(claim) == _normal(decision)
        path = Path(decision["receipt_path"])
        if not path.exists():
            item["state"] = ("previously_sent_outcome_unconfirmed" if path.with_suffix(".request.json").exists()
                             else "unissued")
            continue
        r, new = _future_note(path)
        item["receipt"] = str(path)
        item["state"] = r["status"]
        if new is None:
            continue
        assert r["params"] == old["params"]
        rows = futures_bars(new)
        assert len({x["d"] for x in rows}) == len(rows)
        item.update(last_day=max(x["d"] for x in rows), raw_sha256=r["raw_sha256"],
                    same_bytes_as_earlier=r["raw_sha256"] == old["raw_sha256"])
        latest = [x for x in rows if x["d"] == str(session)]
        item["state"] = "native_daily_file_still_ends_before_close" if not latest else "unusable_native_daily_row"
        if not latest:
            continue
        product = re.match("[A-Z]+", code)[0]
        bar, = daily_rows(latest, "DCE", product, code)
        _, _, _, ds, o, h, l, c, settle, vol, oi, tag = bar
        if not all(isinstance(x, (float, int)) and math.isfinite(x) and x > 0 for x in (o, h, l, c, vol)) \
                or not l <= min(o, c) <= max(o, c) <= h:
            continue
        assert tag == "sina_contract"
        item.update(state="verified_daily_close", close=c, volume=vol, settlement=settle)
        if not re.fullmatch(r"[A-Z]+0", code):
            rid = lane.receipt("cn", datasource_tag=tag, provider="Sina", receipt_path=path, raw_path=new,
                               endpoint=r["url"], received_at=r["finished"],
                               parameters=dict(dataset="cn_daily", venue="DCE", contract_ids=["DCE:" + code],
                                               days=[str(session)], source_parameters=r["params"],
                                               previous_version=old["raw_sha256"],
                                               publication_signal=quotes["raw_sha256"]))["receipt_id"]
            _futbar(lane, bar, rid)
    lane.status = dict(day=str(session), versions=state, utc=now())
    return lane


def remaining_codes(root):
    """Contracts ``dce-futures`` found unreported and the closing-version lane did not cover."""
    root = Path(root)
    earlier = read(root / "dce-futures" / "status.json")["states"]
    extended = read(root / "dce-postclose-futures" / "status.json")["versions"]
    return sorted(s for s, v in earlier.items() if v == "unreported" and s not in extended)


def _remaining_evidence(root, session, code, signal):
    early, note, old, old_last = early_future(root, code)
    assert old_last < str(session)
    if signal.get("day") != str(session) or not signal.get("volume"):
        return None
    path = root / "dce-postclose-remaining-futures" / "native" / f"{code}.json"
    return dict(previous=str(early), prior_raw_sha256=note["raw_sha256"], new_quote=signal["receipt"],
                quote_raw_sha256=signal["raw_sha256"], receipt_path=str(path))


def stage_remaining_futures(home, root, session, release, *, out=None):
    """Stage ``dce-postclose-remaining-futures``: editions whose close and volume match the quote."""
    root, session = Path(root), _day(session)
    dest = root / "dce-postclose-remaining-futures"
    lane = Lane(out or root, dest.name, release)
    codes = remaining_codes(root)
    signals = dated_quotes(root / "sina-postclose-contracts" / "dce-futures-quotes", session, codes)
    records = {}
    for code in codes:
        signal = signals.get(code, {})
        early, note, old, old_last = early_future(root, code)
        case = dict(prior_receipt=str(early), prior_raw_sha256=note["raw_sha256"], prior_latest=old_last,
                    dated_quote=signal)
        records[code] = case
        if old_last >= str(session):
            case["state"] = "later_rows_without_session_row"
            continue
        evidence = _remaining_evidence(root, session, code, signal)
        if evidence is None:
            case["state"] = "no_positive_dated_session_quote"
            continue
        assert read(dest / f"{code}-version.json") == evidence
        path = Path(evidence["receipt_path"])
        if not path.exists():
            case["state"] = "sent_without_complete_receipt" if path.with_suffix(".request.json").exists() else "unissued"
            continue
        r, raw = _future_note(path)
        case.update(state=r["status"], receipt=str(path))
        if raw is None:
            continue
        assert r["params"] == note["params"]
        rows = futures_bars(raw)
        target = [v for v in rows if v["d"] == str(session)]
        assert len(target) <= 1
        case.update(latest=max(x["d"] for x in rows), raw_sha256=r["raw_sha256"])
        if not target:
            case["state"] = "daily_history_still_ends_before_close"
            continue
        bar, = daily_rows(target, "DCE", re.match(r"[A-Z]+", code)[0], code)
        o, h, l, c, settle, vol = bar[4:10]
        if not all(isinstance(x, (float, int)) and math.isfinite(x) and x > 0 for x in (o, h, l, c, vol)) \
                or not l <= min(o, c) <= max(o, c) <= h:
            case["state"] = "no_traded_valid_ohlc"
            continue
        if c != signal["close"] or vol != signal["volume"]:
            case.update(state="quote_and_daily_close_disagree", daily_close=c, daily_volume=vol)
            continue
        rid = lane.receipt("cn", datasource_tag="sina_contract", provider="Sina", receipt_path=path, raw_path=raw,
                           endpoint=r["url"], received_at=r["finished"],
                           parameters=dict(dataset="cn_daily", venue="DCE", contract_ids=["DCE:" + code],
                                           days=[str(session)], source_parameters=r["params"],
                                           previous_version=note["raw_sha256"],
                                           quote_sha256=signal["raw_sha256"]))["receipt_id"]
        _futbar(lane, bar, rid)
        case.update(state="verified_daily_close", close=c, volume=vol)
    counts = Counter(v["state"] for v in records.values())
    lane.status = dict(day=str(session), counts=counts, contracts=records,
                       unissued=sorted(set(codes) - records.keys()), utc=now())
    return lane


# --------------------------------------------------------------------------- IV selection methods

def chosen_iv(groups):
    """Sampled 7-120-day traded-pair parity Black-76 selection (``SAMPLED_METHOD``)."""
    months = defaultdict(list)
    for (product, day, expiry, strike), legs in sorted(groups.items()):
        if set(legs) != {"C", "P"}:
            continue
        call, put_leg = legs["C"], legs["P"]
        t = (expiry - day).days / 365
        forward = strike + (call[0] - put_leg[0]) * math.exp(.02 * t)
        if forward <= 0 or abs(strike / forward - 1) > .10:
            continue
        spot = forward * math.exp(-.02 * t)
        vols = implied_vol_batch([(call[0], spot, strike, t, .02, True), (put_leg[0], spot, strike, t, .02, False)])
        if any(iv is None or not 0 < iv <= 5 for iv in vols):
            continue
        iv = sum(vols) / 2
        error = max(abs(bs_price(spot, strike, t, .02, iv, side == "C") - leg[0]) for side, leg in legs.items())
        assert error < .02
        months[product, day, expiry].append(dict(iv=iv, strike=strike, call=call, put=put_leg, error=error))
    selected = {}
    for (p, d, e), rows in sorted(months.items()):
        item = min(rows, key=lambda x: (abs(x["call"][0] - x["put"][0]), -x["call"][1] - x["put"][1], x["strike"]))
        activity = sum(x["call"][1] + x["put"][1] for x in rows)
        score = (-activity, abs((e - d).days - 30), e)
        if (p, d) not in selected or score < selected[p, d][0]:
            selected[p, d] = (score, dict(product=p, day=d.isoformat(), expiry=e.isoformat(), activity=activity, **item))
    return [item for _, item in selected.values()]


def selected(months, quotes, conflicts, managed):
    """Legacy-solver / retained-close month selection (port of the endpoint stage ``selected``)."""
    choices = {}
    for series, spec in sorted(months.items(), key=lambda entry: (entry[1]["product"], entry[1]["expiry"])):
        product = spec["product"]
        expiry = date.fromisoformat(spec["expiry"])
        grid = spec["grid"]
        rows = {key: value for key, value in quotes[series].items()
                if 0 < (expiry - key[0]).days <= 75 and key[0] not in conflicts[series]}
        if product in PRECISE:
            legs = defaultdict(dict)
            for (_, code) in rows:
                match = CODE.fullmatch(code)
                legs[float(match[3])][match[2]] = code
            grid = [(k, pair["C"], pair["P"]) for k, pair in sorted(legs.items()) if set(pair) == {"C", "P"}]
        points = solve_month("DCE", grid, rows, expiry, {})
        for day, (iv, activity) in points.items():
            if (product, day) not in managed:
                continue
            candidate = dict(product=product, day=day.isoformat(), iv=iv, activity=activity,
                             expiry=expiry.isoformat(), series=series)
            strikes = [(abs(rows[day, c][0] - rows[day, p][0]), strike, c, p) for strike, c, p in grid
                       if rows.get((day, c), (0, 0))[1] > 0 and rows.get((day, p), (0, 0))[1] > 0]
            _, strike, c, p = min(strikes)
            candidate.update(strike=strike, call=c, put=p, call_close=rows[day, c][0], put_close=rows[day, p][0])
            t = (expiry - day).days / 365
            spot = strike * math.exp(-CN_RATE * t) + candidate["call_close"] - candidate["put_close"]
            error = max(abs(bs_price(spot, strike, t, CN_RATE, iv, cp) - price)
                        for cp, price in ((True, candidate["call_close"]), (False, candidate["put_close"])))
            assert error < .02, (product, day, error)
            candidate["repricing_error"] = error
            current = choices.get((product, day))
            if not current or activity > current["activity"]:
                choices[product, day] = candidate
    return choices


def chain_pairs(proof, series):
    """Paired (strike, call, put) symbols from a retained Sina option-chain receipt."""
    raw = Path(proof["raw"]["path"])
    assert lake.digest(raw) == proof["raw"]["sha256"] and lake.digest(Path(proof["receipt"]["path"])) == proof["receipt"]["sha256"]
    matrix = defaultdict(dict)
    for side, rows in read(raw)["result"]["data"].items():
        if side not in ("up", "down"):
            continue
        for row in rows:
            match = CODE.fullmatch(row[-1])
            assert match[1] == series
            matrix[float(match[3])][match[2]] = row[-1]
    return [(k, v["C"], v["P"]) for k, v in sorted(matrix.items()) if v.keys() == {"C", "P"}]


def strike_step(pairs):
    """The native strike spacing of a chain: its smallest positive strike difference."""
    strikes = sorted({k for k, _, _ in pairs})
    return min(b - a for a, b in pairwise(strikes))


def _grid_item(symbol, product, expiry, strike, side, session):
    url = option_url(symbol)
    return dict(symbol=symbol, product=product, expiry=str(expiry), strike=strike, side=side,
                endpoint=OPTION_ENDPOINT, url=url, key=option_key(url, session))


def _derived_rows(lane, decisions, *, plan_path, bundle, release, clock, centers, quality_of, params_of,
                  receipt_key=lambda x: x["tag"]):
    """Index derived receipts (one per ``receipt_key`` group) and add IV rows."""
    groups = defaultdict(list)
    for x in decisions:
        groups[receipt_key(x)].append(x)
    for subset in groups.values():
        e = lane.receipt("history", datasource_tag=subset[0]["tag"], provider="data_providers_derived",
                         receipt_path=plan_path, raw_path=bundle, endpoint=DERIVED_ENDPOINT, received_at=clock,
                         parameters=params_of(subset[0]))
        for x in subset:
            p, d, iv, tag = x["product"], date.fromisoformat(x["day"]), x["iv"], x["tag"]
            expiry = date.fromisoformat(x["expiry"])
            spot = centers.get(p, {}).get(d) if p in LEGACY else None
            lane.add("cn", "iv_history", (d, p, None if p in LEGACY else expiry, iv, spot, tag))
            lane.add("history", "iv_observations_v2",
                     ("CN:DCE:" + p, p, "CN", "DCE", d, tag, tag, x["method"], iv, spot, (expiry - d).days, expiry,
                      None, None, None, e["receipt_id"], e["raw_sha256"], clock, quality_of(x),
                      "cross_source_inconsistent", "not_compared"))


def _clock(clock):
    return clock or datetime.now(UTC).replace(tzinfo=None)


# --------------------------------------------------------------------------- fixed

def derive_fixed(home, root, session, release, *, out=None, clock=None):
    """``screener-iv-dce-fixed``: the sampled method over the stated fixed grid."""
    home, root, session = Path(home), Path(root), _day(session)
    name = "screener-iv-dce-fixed"
    dest = root / name
    base = root / "dce"
    plan = read(base / "plan.json")
    ros = roster(home, session, release)
    grid = ros["fixed"]
    eligible = {r["symbol"] for r in grid}
    by_name = {r["symbol"]: r for r in plan["items"]}
    days = [str(session)]
    products = sorted({r["product"] for r in grid})
    assert len(grid) == len(eligible) and eligible <= by_name.keys()
    meta, blocked, groups = {}, defaultdict(list), defaultdict(dict)
    with _connect(home, release) as db:
        terms = {k: (v[0], v[3], v[5], v[6]) for k, v in _expiry_terms(db, contracts=eligible).items()}
        ids = {u for term in terms.values() for u in term[1:3] if u}
        term_evidence = db.execute("SELECT receipt_id,raw_path,raw_sha256,original_receipt_path,"
                                   "original_receipt_sha256 FROM source_receipts WHERE receipt_id=ANY(?)",
                                   [list(ids)]).fetchall()
    assert {r[0] for r in term_evidence} == ids
    assert all(lake.digest(Path(raw)) == sha and lake.digest(Path(n)) == nh for _, raw, sha, n, nh in term_evidence)
    claims = home.joinpath(*OPTION_CLAIMS)
    for old in grid:
        s, p = old["symbol"], old["product"]
        item = by_name[s]
        assert all(item[k] == old[k] for k in ("symbol", "side", "strike", "expiry", "product", "url"))
        path = base / s / "receipt.json"
        ex = date.fromisoformat(item["expiry"])
        if s not in terms or not path.exists():
            blocked[p].append(s)
            continue
        assert terms[s][0] == ex and terms[s][-1] in EXPIRY_METHODS
        rec = read(path)
        assert rec["url"] == item["url"] and rec["target_session"] == str(session)
        assert read(claims / (item["key"] + ".json"))["receipt_path"] == str(path)
        if rec["status"] != "retained":
            blocked[p].append(s)
            continue
        raw = Path(rec["raw_path"])
        assert lake.digest(raw) == rec["raw_sha256"] and rec["http_status"] == 200
        parsed = option_bars(raw)
        assert len(parsed) == len({r["d"] for r in parsed})
        meta[s] = dict(receipt=str(path), receipt_sha256=lake.digest(path), raw=str(raw), sha256=rec["raw_sha256"],
                       key=item["key"], expiry=str(ex))
        for row in parsed:
            if row["d"] not in days:
                continue
            d = date.fromisoformat(row["d"])
            cl, vol = float(row["c"]), float(row["v"])
            if min(cl, vol) <= 0 or not 7 <= (ex - d).days <= 120:
                continue
            assert vol.is_integer()
            groups[p, d, ex, item["strike"]][item["side"]] = cl, int(vol), s
    choices = chosen_iv({k: v for k, v in groups.items() if k[0] not in blocked})
    orig = ros["fixed_path"]
    bundle = _keep(dest / "selection.json",
                   dict(input_release=release, full_original_grid=str(orig), original_grid_sha256=lake.digest(orig),
                        native_inputs=meta, expiry_evidence=term_evidence, held_products=blocked, choices=choices),
                   ignore=(), unordered=("expiry_evidence",))
    lane = Lane(out or root, name, release)
    clock = _clock(clock)
    for r in choices:
        r.update(tag=SAMPLED_IV, method=SAMPLED_METHOD)
    if choices:
        _derived_rows(lane, choices, plan_path=base / "plan.json", bundle=bundle, release=release, clock=clock,
                      centers={}, quality_of=lambda x: SAMPLED_QUALITY,
                      params_of=lambda x: dict(source_release=release, method=SAMPLED_METHOD, first=days[0], last=days[-1]))
    have = {(r["product"], r["day"]) for r in choices}
    lane.status = dict(source_release=release, products=products, fixed_grid_held=blocked,
                       accepted_by_product=Counter(r["product"] for r in choices),
                       unfilled=[dict(product=p, day=d, reason="protected incomplete fixed grid" if p in blocked
                                      else "no eligible positive common traded pair")
                                 for p in products for d in days if (p, d) not in have],
                       raw_inputs=str(bundle))
    return lane


# --------------------------------------------------------------------------- adaptive / extended

def _main_notes(root, session, legacy, folder):
    centers, notes = {}, {}
    for prod in sorted(legacy):
        code = prod + "0"
        note = folder / f"{code}.json"
        if not note.exists() and not note.with_suffix(".request.json").exists():
            fallback = root / "dce-futures" / "native" / note.name
            if fallback.exists():
                note = fallback
        if not note.exists():
            continue
        rec = read(note)
        if rec["status"] != "retained":
            continue
        raw = Path(rec["raw_path"])
        assert lake.digest(raw) == rec["raw_sha256"] and rec["params"] == dict(symbol=code, type=_key(session))
        data = futures_bars(raw)
        centers[prod] = {date.fromisoformat(r["d"]): float(r["c"]) for r in data if float(r["c"]) > 0}
        notes[code] = dict(receipt=str(note), sha256=lake.digest(note), raw_sha256=rec["raw_sha256"])
    return centers, notes


def _series_values(home, root, session, release, markets, futures_stage):
    with _connect(home, release) as db:
        available = db.execute("SELECT upper(contract),day,close,volume FROM futures_daily WHERE venue='DCE' AND "
                               "source='sina_contract' AND product=ANY(?) AND day=? AND close>0 AND volume>0",
                               [markets, session]).fetchall()
    fresh = read(futures_stage)["artifacts"]["cn.futures_daily"]
    assert lake.digest(Path(fresh["path"])) == fresh["sha256"]
    with lake.configured_connection() as db:
        incoming = db.execute("SELECT upper(contract),day,close,volume FROM read_parquet(?) WHERE venue='DCE' AND "
                              "source='sina_contract' AND product=ANY(?) AND day=? AND close>0 AND volume>0",
                              [fresh["path"], markets, session]).fetchall()
    values = {(s, d): (c, v) for s, d, c, v in available}
    for s, d, c, v in incoming:
        assert (s, d) not in values or values[s, d] == (c, v)
        values[s, d] = c, v
    return values


def _grids(root, session, ros, legacy, centers, values, todo=None):
    """Per (product, day) strike grids from the stated chains and the session's closes."""
    holds, wanted = [], {}
    d = session
    for series, proof in ros["chains"].items():
        prod = re.match(r"[a-z]+", series)[0].upper()
        expiry = date.fromisoformat(ros["months"][series]["expiry"])
        full = chain_pairs(proof, series)
        if todo is not None and (prod, str(d)) not in todo:
            continue
        quote = values.get((series.upper(), d))
        if not quote or (prod in legacy and d not in centers.get(prod, {})):
            holds.append(dict(product=prod, day=str(d), reason=UNAVAILABLE))
            continue
        if prod not in legacy and prod not in PRECISE:
            # Sampled three-strike selection: the series must be the most active of it and the two
            # following delivery months, each proven by a retained native file.
            months = [series.upper()[:-4] + f"{(m.year % 100):02d}{m.month:02d}"
                      for m in (_add_month(expiry, k) for k in (1, 2, 3))]
            monthly = [(values.get((code, d), (0, 0))[1], code) for code in months]
            others = [root / "dce-futures/native" / f"{code}.json" for _, code in monthly]
            if not all(v.exists() and read(v)["status"] == "retained" for v in others) or max(monthly)[1] != series.upper():
                holds.append(dict(product=prod, day=str(d), reason="current_highest_volume_optionable_month_not_proven"))
                continue
            step = strike_step(full)
            center = round(quote[0] / step) * step
            grid = [v for v in full if v[0] in {center - step, center, center + step}]
            if len(grid) != 3:
                holds.append(dict(product=prod, day=str(d), reason="adaptive_three_strikes_absent_from_native_chain"))
                continue
        else:
            grid = wanted_strikes(full, centers[prod] if prod in legacy else {d: quote[0]},
                                  expiry - timedelta(days=75) if prod in legacy else d, d,
                                  pad=2 if prod in legacy else 3, max_strikes=12)
        if not grid:
            holds.append(dict(product=prod, day=str(d), reason="no_eligible_chain_grid"))
            continue
        wanted[prod, d] = grid
    return holds, wanted


def _add_month(expiry, k):
    """The delivery month k months after the month whose options expire on ``expiry``.

    DCE options expire in the month before delivery, so k=1 is the series' own delivery month.
    """
    month = expiry.month - 1 + k
    return date(expiry.year + month // 12, month % 12 + 1, 1)


def _adaptive_plan(home, root, session, release, *, extended):
    """Shared planning of the adaptive and extended lanes; returns the planning context."""
    home, root, session = Path(home), Path(root), _day(session)
    original = root / "screener-iv-dce-adaptive"
    ros = roster(home, session, release)
    plan = read(root / "dce" / "plan.json")
    legacy = set(ros["main_series"])
    markets = sorted({v["product"] for v in ros["months"].values()})
    expiries = {date.fromisoformat(v["expiry"]) for v in ros["months"].values()}
    todo = missing_codes = None
    if extended:
        held = read(original / "status.json")["held"]
        todo = {(x["product"], x["day"]) for x in held}
        missing_codes = {k for x in held for k in x.get("missing", [])}
    centers, source_notes = _main_notes(root, session, legacy, original / "main")
    with _connect(home, release) as db:
        refs = _expiry_terms(db, expiries=expiries)
        if extended:
            product_links = {}
            for sym, terms in refs.items():
                match = CODE.fullmatch(sym)
                if match and match[1] in ros["months"]:
                    product_links.setdefault(match[1], set()).add(tuple(terms))
            for sym in missing_codes:
                links = product_links.get(CODE.fullmatch(sym)[1], set())
                if len(links) != 1:
                    continue
                [ref] = links
                found = {r[0] for r in db.execute("SELECT receipt_id FROM source_receipts WHERE receipt_id=ANY(?)",
                                                  [list({ref[3], ref[5]})]).fetchall()}
                assert found == {ref[3], ref[5]}
                assert ref[0] in expiries and str(ref[2]) < str(session)
                refs[sym] = ref
    values = _series_values(home, root, session, release, markets, root / "dce-futures/normalized/stage.json")
    holds, wanted = _grids(root, session, ros, legacy, centers, values, todo)
    current = {r["symbol"]: r for r in plan["items"]}
    grid_items = {}
    for (prod, d), grid in wanted.items():
        series = next(s for s, v in ros["months"].items() if v["product"] == prod)
        expiry = ros["months"][series]["expiry"]
        for strike, call, put in grid:
            for side, sym in (("C", call), ("P", put)):
                grid_items[sym] = _grid_item(sym, prod, expiry, strike, side, session)
    document = dict(target=str(session), input_release=release, prior_chains=str(ros["months_path"]),
                    main=source_notes, items=grid_items,
                    grids=[dict(product=p, day=str(d), grid=g) for (p, d), g in wanted.items()], held=holds)
    return dict(ros=ros, legacy=legacy, centers=centers, source_notes=source_notes, refs=refs, holds=holds,
                wanted=wanted, current=current, grid_items=grid_items, missing_codes=missing_codes,
                document=document)


def plan_adaptive(home, root, session, release, *, extended=False):
    """Write (or verify) ``adaptive-plan.json`` and return the option items still to request.

    Items come in request order (BZ first) for ``acquire_options`` into the lane's ``options``
    folder: adaptive requests grid contracts outside the session roster, extended requests only
    the contracts the adaptive lane recorded missing; both need corroborated expiry terms.
    """
    root = Path(root)
    name = "screener-iv-dce-extended" if extended else "screener-iv-dce-adaptive"
    ctx = _adaptive_plan(home, root, session, release, extended=extended)
    _keep(root / name / "adaptive-plan.json", ctx["document"], ignore=())
    claims = Path(home).joinpath(*OPTION_CLAIMS)
    items = []
    for sym, it in sorted(ctx["grid_items"].items(), key=lambda kv: (kv[1]["product"] != "BZ", kv[0])):
        wanted = sym in ctx["missing_codes"] if extended else sym not in ctx["current"]
        if wanted and sym in ctx["refs"] and not (claims / (it["key"] + ".json")).exists() \
                and not (root / name / "options" / sym / "receipt.json").exists():
            items.append(it)
    return items


def _adaptive(home, root, session, release, *, name, out, clock, extended):
    home, root, session = Path(home), Path(root), _day(session)
    f = root / name
    original = root / "screener-iv-dce-adaptive"
    ctx = _adaptive_plan(home, root, session, release, extended=extended)
    ros, legacy, centers, source_notes = ctx["ros"], ctx["legacy"], ctx["centers"], ctx["source_notes"]
    refs, holds, wanted, current = ctx["refs"], ctx["holds"], ctx["wanted"], ctx["current"]
    grid_items, missing_codes = ctx["grid_items"], ctx["missing_codes"]
    plan_path = _keep(f / "adaptive-plan.json", ctx["document"], ignore=())
    lane = Lane(out or root, name, release)
    captures, quotes = {}, defaultdict(dict)
    sources = {**current, **(read(original / "adaptive-plan.json")["items"] if extended else {}), **grid_items}
    for sym, it in sources.items():
        if sym not in refs:
            continue
        found = _option_receipt(home, it)
        if not found or found[2] is None:
            continue
        note, rec, raw = found
        assert rec["target_session"] == str(session)
        terms = refs[sym]
        expiry = terms[0]
        assert str(expiry) == it["expiry"] and terms[-1] in EXPIRY_METHODS
        series = sym.split(it["side"], 1)[0]
        data = [r for r in option_bars(raw) if r["d"] == str(session)]
        captures[sym] = dict(raw=str(raw), raw_sha256=rec["raw_sha256"], receipt=str(note),
                             receipt_sha256=lake.digest(note), terms=terms)
        own = (lambda s: s in missing_codes) if extended else (lambda s: s not in current)
        bars = []
        for row in option_rows(data, "DCE", it["product"], sym, expiry, session):
            _, _, _, ex, k, side, d, o, h, l, c, v, *fields = row
            assert (k, side, ex) == (it["strike"], it["side"], expiry)
            if min(c, v) <= 0:
                continue
            quotes[series][d, sym] = (float(c), float(v))
            if own(sym):
                if o == h == l == 0:
                    o = h = l = None
                else:
                    assert l <= min(o, c) <= max(o, c) <= h
                bars.append((*row[:2], series, ex, k, side, d, o, h, l, c, v, *fields))
        if bars:
            rid = lane.receipt("cn", datasource_tag=BARS, provider="Sina", receipt_path=note, raw_path=raw,
                               endpoint=it["url"], received_at=rec["finished_utc"],
                               parameters=dict(dataset="cn_option_bars", venue="DCE", contract_ids=[sym],
                                               days=sorted(str(b[6]) for b in bars)))["receipt_id"]
            for bar in bars:
                _option(lane, bar, rid, terms[1:])
    decisions = []
    for (prod, d), grid in wanted.items():
        codes = {s for _, c, p in grid for s in (c, p)}
        missing = codes - captures.keys()
        if missing:
            holds.append(dict(product=prod, day=str(d), reason="incomplete_original_strike_grid_or_expiry_evidence",
                              missing=sorted(missing)))
            continue
        ser = next(s for s, v in ros["months"].items() if v["product"] == prod)
        expiry = date.fromisoformat(ros["months"][ser]["expiry"])
        q = {(dt, s): vals for (dt, s), vals in quotes[ser].items() if dt == d and (s in codes or prod in PRECISE)}
        sampled = prod not in legacy and prod not in PRECISE
        if sampled:
            legs = defaultdict(dict)
            for (dt, s), (c, v) in q.items():
                mm = CODE.fullmatch(s)
                legs[prod, d, expiry, float(mm[3])][mm[2]] = c, v, s
            chosen = chosen_iv(legs)
        else:
            chosen = list(selected({ser: dict(product=prod, expiry=str(expiry), grid=grid)}, {ser: q},
                                   defaultdict(set), {(prod, d)}).values())
        if not chosen:
            holds.append(dict(product=prod, day=str(d), reason="no_eligible_traded_pair"))
            continue
        [obs] = chosen
        decisions.append(dict(obs, series=ser, tag=SAMPLED_IV if sampled else legacy_source(prod),
                              method=SAMPLED_METHOD if sampled else legacy_method(prod)))
    bundle = _keep(f / "selection.json",
                   dict(choices=decisions, holds=holds, strike_inputs=captures, main=source_notes, chains=ros["chains"],
                        underlying_price_stage=str(root / "dce-futures/normalized/stage.json"), input_release=release,
                        utc=now()))
    clock = _clock(clock)
    _derived_rows(lane, decisions, plan_path=plan_path, bundle=bundle, release=release, clock=clock, centers=centers,
                  quality_of=lambda x: SAMPLED_QUALITY if x["tag"] == SAMPLED_IV else DERIVED_QUALITY,
                  params_of=lambda x: dict(method=x["method"], input_release=release))
    lane.status = dict(input_release=release, accepted_by_product=Counter(x["product"] for x in decisions),
                       held=holds, utc=now())
    return lane


def derive_adaptive(home, root, session, release, *, out=None, clock=None):
    """``screener-iv-dce-adaptive``: adaptive grids from the stated chains and session closes."""
    return _adaptive(home, root, session, release, name="screener-iv-dce-adaptive", out=out, clock=clock,
                     extended=False)


def derive_extended(home, root, session, release, *, out=None, clock=None):
    """``screener-iv-dce-extended``: the adaptive selection for products held on missing strikes."""
    return _adaptive(home, root, session, release, name="screener-iv-dce-extended", out=out, clock=clock,
                     extended=True)


# --------------------------------------------------------------------------- posted

def _posted_future(root, session, code):
    later = root / "dce-postclose-futures" / "daily" / f"{code}.json"
    old = root / ("screener-iv-dce-adaptive/main" if code.endswith("0") else "dce-futures/native") / f"{code}.json"
    for p in (later, old):
        if not p.exists():
            continue
        n = read(p)
        if n["status"] != "retained":
            continue
        raw = Path(n["raw_path"])
        assert lake.digest(raw) == n["raw_sha256"] and n["params"] == dict(symbol=code, type=_key(session))
        data = futures_bars(raw)
        closes = {date.fromisoformat(r["d"]): float(r["c"]) for r in data if float(r["c"]) > 0}
        assert len(data) == len({r["d"] for r in data})
        if session in closes and any(r["d"] == str(session) and float(r["v"]) > 0 for r in data):
            return closes, dict(receipt=str(p), raw_sha256=n["raw_sha256"], receipt_sha256=lake.digest(p))
    return {}, dict(early_receipt=str(old), version_check=str(root / "dce-postclose-futures" / "status.json"))


def plan_posted(home, root, session, release):
    """Grids and option items for the products the extended lane held on an unavailable close."""
    home, root, session = Path(home), Path(root), _day(session)
    earlier = root / "screener-iv-dce-extended" / "status.json"
    unresolved = [v["product"] for v in read(earlier)["held"]]
    ros = roster(home, session, release)
    legacy = set(ros["main_series"])
    series_of = {v["product"]: s for s, v in ros["months"].items()}
    inputs, grids, chains, plan, holds, spots = {}, {}, {}, {}, [], {}
    for prod in unresolved:
        ser = series_of[prod]
        expiry = date.fromisoformat(ros["months"][ser]["expiry"])
        actual, inputs[ser.upper()] = _posted_future(root, session, ser.upper())
        if prod in legacy:
            centers, inputs[prod + "0"] = _posted_future(root, session, prod + "0")
        else:
            centers = actual
        if session not in actual or session not in centers:
            needed = [ser.upper(), prod + "0"] if prod in legacy else [ser.upper()]
            holds.append(dict(product=prod, day=str(session), reason=UNAVAILABLE,
                              missing=[k for k in needed if "receipt" not in inputs[k]]))
            continue
        spots[prod] = centers[session] if prod in legacy else None
        chains[ser] = ros["chains"][ser]
        pairs = chain_pairs(chains[ser], ser)
        grid = wanted_strikes(pairs, centers, expiry - timedelta(days=75) if prod in legacy else session, session,
                              pad=2 if prod in legacy else 3, max_strikes=12)
        if not grid:
            holds.append(dict(product=prod, day=str(session), reason="no_eligible_chain_grid"))
            continue
        grids[prod] = grid
        for k, c, p in grid:
            for cp, symbol in (("C", c), ("P", p)):
                plan[symbol] = dict(symbol=symbol, product=prod, side=cp, strike=k, expiry=str(expiry),
                                    url=option_url(symbol), endpoint=OPTION_ENDPOINT,
                                    key=option_key(option_url(symbol), session))
    document = dict(futures=inputs, chains=chains, grids=grids, items=plan, early_status=str(earlier), day=str(session))
    return document, holds, spots, ros


def _posted_terms(db, plan, expiries):
    terms = _expiry_terms(db, expiries=expiries)
    candidate = defaultdict(set)
    for symbol, v in terms.items():
        match = CODE.fullmatch(symbol)
        if match:
            candidate[match[1]].add(v)
    for symbol in plan.keys() - terms.keys():
        links = candidate[CODE.fullmatch(symbol)[1]]
        if len(links) != 1:
            continue
        v, = links
        ids = {v[3], v[5]}
        assert v[0] in expiries and v[-1] in EXPIRY_METHODS
        assert {r[0] for r in db.execute("SELECT receipt_id FROM source_receipts WHERE receipt_id=ANY(?)",
                                         [list(ids)]).fetchall()} == ids
        terms[symbol] = v
    return terms


def plan_posted_options(home, root, session, release):
    """Write (or verify) the posted plan; return its option items with corroborated terms and no claim."""
    home, root, session = Path(home), Path(root), _day(session)
    document, *_ = plan_posted(home, root, session, release)
    _keep(root / "screener-iv-dce-posted" / "plan.json", document, ignore=())
    plan = document["items"]
    expiries = {date.fromisoformat(i["expiry"]) for i in plan.values()}
    with _connect(home, release) as db:
        terms = _posted_terms(db, plan, expiries) if expiries else {}
    claims = home.joinpath(*OPTION_CLAIMS)
    return [it for sym, it in plan.items() if sym in terms and not (claims / (it["key"] + ".json")).exists()]


def derive_posted(home, root, session, release, *, out=None, clock=None):
    """``screener-iv-dce-posted``: adaptive selection over the later posted daily files."""
    home, root, session = Path(home), Path(root), _day(session)
    name = "screener-iv-dce-posted"
    dest = root / name
    document, holds, spots, ros = plan_posted(home, root, session, release)
    planned = _keep(dest / "plan.json", document, ignore=())
    plan, grids = document["items"], document["grids"]
    legacy = set(ros["main_series"])
    by_name = {v["symbol"]: v for v in read(root / "dce" / "plan.json")["items"]}
    expiries = {date.fromisoformat(v["expiry"]) for v in ros["months"].values()}
    with _connect(home, release) as db:
        terms = _posted_terms(db, plan, expiries)
    staged = {}
    with lake.configured_connection() as db:
        for earlier in ("dce", "screener-iv-dce-adaptive", "screener-iv-dce-extended"):
            art = read(root / earlier / "normalized/stage.json")["artifacts"].get("cn.option_bars")
            if not art:
                continue
            assert lake.digest(Path(art["path"])) == art["sha256"]
            staged.update({s: (c, v) for s, c, v in db.execute(
                "SELECT contract,close,volume FROM read_parquet(?) WHERE source='sina_all_strikes' AND day=?",
                [art["path"], session]).fetchall()})
    lane = Lane(out or root, name, release)
    captures, quotes, missing = {}, defaultdict(dict), {}
    eligible = {s: i for s, i in by_name.items() if i["product"] in grids and i["product"] not in legacy}
    eligible.update(plan)
    for sym, item in eligible.items():
        prod = item["product"]
        ser = next(s for s, v in ros["months"].items() if v["product"] == prod)
        found = _option_receipt(home, item)
        if sym not in terms or not found:
            missing[sym] = "no_qualified_term_or_original_request"
            continue
        n, r, raw = found
        if raw is None:
            missing[sym] = r["status"]
            continue
        assert r["target_session"] == str(session)
        data = [row for row in option_bars(raw) if row["d"] == str(session)]
        assert len(data) <= 1
        term = terms[sym]
        expiry = term[0]
        assert str(expiry) == item["expiry"] and term[-1] in EXPIRY_METHODS
        captures[sym] = dict(receipt=str(n), receipt_sha256=lake.digest(n), raw_sha256=r["raw_sha256"],
                             latest=r.get("latest"), native_day_present=bool(data), expiry_terms=term)
        for rb in option_rows(data, "DCE", prod, sym, expiry, session):
            _, _, _, ex, k, cp, ds, o, h, l, c, vol, *rest = rb
            assert (k, cp, ex) == (item["strike"], item["side"], expiry)
            if min(c, vol) <= 0:
                continue
            quotes[ser][ds, sym] = (float(c), float(vol))
            if sym in staged:
                assert staged[sym] == (c, vol)
                continue
            if (o, h, l) == (0, 0, 0):
                o = h = l = None
            else:
                assert l <= min(o, c) <= max(o, c) <= h
            rid = lane.receipt("cn", datasource_tag=BARS, provider="Sina", receipt_path=n, raw_path=raw,
                               endpoint=r["url"], received_at=r["finished_utc"],
                               parameters=dict(dataset="cn_option_bars", venue="DCE", contract_ids=[sym],
                                               days=[str(session)]))["receipt_id"]
            _option(lane, (*rb[:2], ser, ex, k, cp, ds, o, h, l, c, vol, *rest), rid, term[1:])
    choices = []
    for prod, grid in grids.items():
        ser = next(s for s, v in ros["months"].items() if v["product"] == prod)
        expiry = ros["months"][ser]["expiry"]
        syms = {s for _, c, p in grid for s in (c, p)}
        unverified = sorted(syms - captures.keys())
        if unverified:
            holds.append(dict(product=prod, day=str(session), reason="incomplete_original_strike_grid_or_expiry_evidence",
                              missing={s: missing.get(s) for s in unverified}))
            continue
        chosen = list(selected({ser: dict(product=prod, expiry=expiry, grid=grid)}, {ser: quotes[ser]},
                               defaultdict(set), {(prod, session)}).values())
        if not chosen:
            holds.append(dict(product=prod, day=str(session), reason="no_eligible_traded_pair"))
            continue
        choice, = chosen
        choices.append(dict(choice, source=legacy_source(prod), method=legacy_method(prod),
                            underlying_close=spots[prod]))
    bundle = _keep(dest / "selection.json",
                   dict(input_release=release, day=str(session), originals=captures, chains=document["chains"],
                        futures=document["futures"], choices=choices, holds=holds),
                   ignore=(), unordered=("choices", "holds"))
    clock = _clock(clock)
    decisions = [dict(c, tag=c["source"]) for c in choices]
    _derived_rows(lane, decisions, plan_path=planned, bundle=bundle, release=release, clock=clock,
                  centers={c["product"]: {session: c["underlying_close"]} for c in choices},
                  quality_of=lambda x: DERIVED_QUALITY,
                  params_of=lambda x: dict(method=x["method"], input_release=release, day=str(session),
                                           product=x["product"]),
                  receipt_key=lambda x: x["product"])
    lane.status = dict(day=str(session), accepted_by_product={c["product"]: c["iv"] for c in choices}, held=holds,
                       selection=str(bundle), utc=now())
    return lane


# --------------------------------------------------------------------------- per-session outcome

def session_outcomes(root, session, products=REGISTERED):
    """One explicit outcome per registered DCE series for the session.

    A product is ``published`` by the first lane that selected it; otherwise it is ``held``
    with every lane's recorded reason. A product no lane addressed is ``not_addressed`` (an
    error for the caller to resolve), never silently absent. J on 2026-12-09 is held by the
    fixed lane: no same-strike call/put pair with positive close and volume passed the
    sampled method's forward/IV filters ("no eligible positive common traded pair").
    """
    root, day = Path(root), str(_day(session))
    out, reasons = {}, defaultdict(list)
    fixed = root / "screener-iv-dce-fixed" / "status.json"
    if fixed.is_file():
        status = read(fixed)
        for p in status["accepted_by_product"]:
            out.setdefault(p, dict(state="published", lane="screener-iv-dce-fixed", tag=SAMPLED_IV))
        for u in status["unfilled"]:
            if u["day"] == day:
                reasons[u["product"]].append(dict(lane="screener-iv-dce-fixed", reason=u["reason"]))
    for lane in ("screener-iv-dce-adaptive", "screener-iv-dce-extended", "screener-iv-dce-posted"):
        path = root / lane / "status.json"
        if not path.is_file():
            continue
        status = read(path)
        for p in status["accepted_by_product"]:
            out.setdefault(p, dict(state="published", lane=lane,
                                   tag=SAMPLED_IV if p not in LEGACY and p not in PRECISE else legacy_source(p)))
        for h in status["held"]:
            if h["day"] == day:
                reasons[h["product"]].append(dict(lane=lane, reason=h["reason"]))
    for p in products:
        if p not in out:
            out[p] = dict(state="held", reasons=reasons[p]) if reasons[p] else dict(state="not_addressed")
    return {p: out[p] for p in products}
