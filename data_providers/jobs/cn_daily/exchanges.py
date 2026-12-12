"""Acquire one session's official CFFEX, CZCE, SHFE/INE and GFEX daily reports.

Each lane is one dated public file. A lane is never requested twice: an existing lane
folder, a published receipt for the same endpoint and session, or a global claim makes it
``protected``. The request is written before the network call and the response bytes are
retained even when validation fails, which leaves an uncertain attempt that is not
replayed automatically. A failed lane stops that lane only.
"""
import json
from contextlib import ExitStack
from datetime import date
from email.utils import parsedate_to_datetime
from hashlib import sha256
from pathlib import Path
from xml.etree import ElementTree as ET

import requests

from data_providers import lake
from data_providers.providers.cffex_history import futures_daily

from .run import SHANGHAI, locked, now, read, save

CZCE = "https://www.czce.com.cn/cn/DFSStaticFiles"
GFEX = "http://www.gfex.com.cn/u/interfacesWebTiDayQuotes/loadList"
GFEX_REFERER = "http://www.gfex.com.cn/gfex/rihq/hqsj_tjsj.shtml"
SHFE = "https://www.shfe.com.cn/data"
MAX_BYTES = 24_000_000
VENUES = {
    "cffex": ("cffex", "cffex-terms"),
    "czce": ("czce-futures", "czce-options", "czce-option-reference"),
    "shfe": ("shfe-futures", "shfe-options", "shfe-master"),
    "gfex": ("gfex-futures", "gfex-options"),
}
# Global claim indexes shared with earlier CZCE acquisitions.
CLAIMS = {"czce-futures": "czce-dated-futures-claims", "czce-options": "czce-dated-option-claims"}


def endpoint(lane, session):
    """Return the (url, POST form or None) for one dated lane."""
    stamp = f"{session:%Y%m%d}"
    folder = f"{session:%Y%m}/{session:%d}"
    table = {
        "cffex": (f"http://www.cffex.com.cn/sj/hqsj/rtj/{folder}/{stamp}_1.csv", None),
        "cffex-terms": (f"http://www.cffex.com.cn/sj/jycs/{folder}/index.xml", None),
        "czce-futures": (f"{CZCE}/Future/{session.year}/{stamp}/FutureDataDaily.txt", None),
        "czce-options": (f"{CZCE}/Option/{session.year}/{stamp}/OptionDataDaily.txt", None),
        "czce-option-reference": (f"{CZCE}/Option/{session.year}/{stamp}/OptionDataReferenceData.xml", None),
        "shfe-futures": (f"{SHFE}/tradedata/future/dailydata/kx{stamp}.dat", None),
        "shfe-options": (f"{SHFE}/tradedata/option/dailydata/kx{stamp}.dat", None),
        "shfe-master": (f"{SHFE}/busiparamdata/option/ContractBaseInfo{stamp}.dat", None),
        "gfex-futures": (GFEX, {"trade_date": stamp, "trade_type": "0"}),
        "gfex-options": (GFEX, {"trade_date": stamp, "trade_type": "1"}),
    }
    return table[lane]


def lane_folder(root, lane, session):
    """Established layout: ``<venue>/<session>/<lane>``; the SHFE master keeps its own folder."""
    if lane == "shfe-master":
        return Path(root) / "shfe-masters" / str(session)
    return Path(root) / lane.split("-")[0] / str(session) / lane


def semantic_key(url, params, session):
    values = params or {"session_date": str(session)}
    payload = json.dumps(dict(endpoint=url, parameters=values), sort_keys=True, separators=(",", ":"))
    return sha256(payload.encode()).hexdigest(), values


def validate(lane, body, session, params=None, last_modified=None):
    """Return the native record count, or raise when the body is not this session's report."""
    stamp = f"{session:%Y%m%d}"
    if lane.startswith("gfex"):
        doc = json.loads(body)
        assert str(doc["code"]) == "0" and doc["data"]
        assert doc["param"] == {k: [v] for k, v in params.items()}
        return len(doc["data"])
    if lane == "shfe-master":
        doc = json.loads(body)
        rows = doc["OptionContractBaseInfo"]
        assert doc["report_date"] == stamp and len({r["INSTRUMENTID"] for r in rows}) == len(rows) > 100
        return len(rows)
    if lane.startswith("shfe"):
        doc = json.loads(body)
        assert doc["report_date"] == stamp and doc["o_curinstrument"]
        return len(doc["o_curinstrument"])
    if lane == "czce-option-reference":
        doc = ET.fromstring(body)
        assert len(list(doc)) > 100
        assert last_modified and parsedate_to_datetime(last_modified).astimezone(SHANGHAI).date() == session
        return len(list(doc))
    if lane.startswith("czce"):
        label = "期货" if lane == "czce-futures" else "期权"
        title, header, *rows = body.decode("utf-8-sig").splitlines()
        assert title.strip() == f"郑州商品交易所{label}每日行情表({session})"
        assert {"合约代码", "昨结算", "今结算"} <= {x.strip() for x in header.split("|")}
        assert rows and rows[-1].split("|")[0].strip() == "总计"
        return len(rows)
    if lane == "cffex-terms":
        doc = ET.fromstring(body)
        assert doc.tag == "tradeproperty" and len(doc) > 100
        assert all(x.findtext("TRADING_DAY") == stamp for x in doc)
        return len(doc)
    if lane == "cffex":
        return len(futures_daily(body, session))
    raise ValueError(f"Unknown lane {lane}")


def published_endpoints(home, release, lanes, session):
    """(endpoint, session) pairs that the parent release already holds receipts for."""
    urls = {endpoint(lane, session)[0] for lane in lanes}
    with lake.connect_store(home, "cn", backend="parquet", release=release) as db:
        db.execute("SET threads=1")
        rows = db.execute("""SELECT DISTINCT endpoint,
                coalesce(json_extract_string(native_parameters,'$.day'),
                         json_extract_string(native_parameters,'$.trade_date')) FROM source_receipts
                WHERE endpoint=ANY(?)""", [sorted(urls)]).fetchall()
    held = set()
    gfex_stamp = f"{session:%Y%m%d}"
    for url, day in rows:
        if url == GFEX:
            if day in (str(session), gfex_stamp):
                held.add(url)
        else:
            held.add(url)  # every other endpoint is unique to its session
    return held


def fetch(client, url, params, raw):
    if params:
        reply = client.post(url, data=params, headers={"Referer": GFEX_REFERER},
                            timeout=(6, 25), allow_redirects=False, stream=True)
    else:
        reply = client.get(url, timeout=(6, 35), allow_redirects=False, stream=True)
    with reply:
        meta = dict(http_status=reply.status_code, last_modified=reply.headers.get("Last-Modified"))
        with raw.open("xb") as handle:
            for chunk in reply.iter_content(65536):
                handle.write(chunk)
                if handle.tell() > MAX_BYTES:
                    raise ValueError("Maximum retained daily report size")
        return meta


def acquire_venue(home, root, session, venue, release, *, client=None):
    """Request every unprotected lane of one venue for one session; return its outcomes."""
    session = date.fromisoformat(str(session))
    home, root = Path(home), Path(root)
    base = home / "var" / "maintenance"
    lanes = VENUES[venue]
    (root / venue).mkdir(parents=True, exist_ok=True)
    items, stops = [], {}
    with ExitStack() as stack:
        stack.enter_context(locked(base / f"{venue}-daily-acquisition.lock"))
        if venue == "czce":
            stack.enter_context(locked(base / "czce-option-reference.lock"))
        if client is None:
            client = stack.enter_context(requests.Session())
            client.trust_env = False
            client.headers.update({"User-Agent": "Mozilla/5.0", "Accept": "*/*"})
        held = published_endpoints(home, release, lanes, session)
        for lane in lanes:
            url, params = endpoint(lane, session)
            key, values = semantic_key(url, params, session)
            claim = home / "var" / "locks" / CLAIMS[lane] / f"{key}.json" if lane in CLAIMS else None
            dest = lane_folder(root, lane, session)
            if lane in stops:
                items.append(dict(day=str(session), lane=lane, state="unissued_after_hold"))
                continue
            if dest.exists() or url in held or (claim and claim.exists()):
                items.append(dict(day=str(session), lane=lane, state="protected"))
                continue
            dest.mkdir(parents=True)
            request = dict(day=str(session), lane=lane, endpoint=url, parameters=values, requested_utc=now(),
                           retries=0, automatic_redirects=False, semantic_key=key)
            if claim:
                claim.parent.mkdir(parents=True, exist_ok=True)
                with claim.open("x") as handle:
                    json.dump(dict(request, request_path=str(dest / "request.json")), handle)
            save(dest / "request.json", request)
            result = dict(request, state="failed_or_uncertain_no_replay")
            raw = dest / "response.dat"
            try:
                result.update(fetch(client, url, params, raw))
                if result["http_status"] != 200:
                    raise ValueError(f"Unexpected response status {result['http_status']}")
                result.update(state="downloaded_validated",
                              native_records=validate(lane, raw.read_bytes(), session, params,
                                                      result.get("last_modified")))
            except (requests.RequestException, OSError, AssertionError, ValueError,
                    KeyError, TypeError, ET.ParseError) as exc:
                result["error_type"] = type(exc).__name__
                stops[lane] = str(session)
            if raw.exists():
                result.update(raw_path=str(raw), raw_bytes=raw.stat().st_size, raw_sha256=lake.digest(raw))
            result["received_at"] = now()
            save(dest / "result.json", result)
            items.append({k: result.get(k) for k in
                          ("day", "lane", "state", "http_status", "native_records", "error_type")})
            save(root / venue / "progress.json", items)
    status = dict(release=release, session=str(session), items=items, holds=stops, completed_utc=now())
    save(root / venue / "status.json", status)
    return status


def retained(folder):
    """Return (result note path, raw path, note) for a validated retained lane, or raise."""
    folder = Path(folder)
    note = read(folder / "result.json")
    raw = Path(note["raw_path"])
    assert note["state"] == "downloaded_validated" and note["http_status"] == 200
    assert raw == folder / "response.dat" and raw.stat().st_size == note["raw_bytes"]
    assert lake.digest(raw) == note["raw_sha256"]
    return folder / "result.json", raw, note
