"""Synthetic checks of the GFEX extra lanes: parsing, selection rules and once-only acquisition."""
import json
import math
from datetime import UTC, date, datetime
from decimal import Decimal

import pytest

from data_providers.compute.bs import bs_price
from data_providers.jobs.cn_daily import gfex_extra as g
from data_providers.jobs.history.cn_iv.solve import CN_RATE

DAY = date(2026, 12, 9)


def save(path, obj):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(obj))
    return path


def sina_body(rows):
    return ("/*<script>location.href='//sina.com';</script>*/\nvar _option_daily=(" + json.dumps(rows) + ");").encode()


def test_native_bars(tmp_path):
    raw = tmp_path / "r.dat"
    raw.write_bytes(sina_body([{"o": "1", "h": "2", "l": "1", "c": "2", "v": "3", "d": "2026-12-09"}]))
    assert g.native_bars(raw)[0]["d"] == "2026-12-09"
    raw.write_bytes(b"var _option_daily=(null);")
    assert g.native_bars(raw) == []


def report(tmp_path, records, *, complete=True, truncate=0):
    folder = tmp_path / "gfex" / str(DAY) / "gfex-options"
    folder.mkdir(parents=True)
    body = json.dumps({"code": "0", "param": {"trade_date": ["20261209"], "trade_type": ["1"]}, "data": records},
                      ensure_ascii=False, separators=(",", ":")).encode()
    if truncate:
        body = body[:-truncate]
    raw = folder / "response.dat"
    raw.write_bytes(body)
    from data_providers import lake
    save(folder / "result.json", dict(http_status=200, parameters={"trade_date": "20261209", "trade_type": "1"},
                                      raw_path=str(raw), raw_sha256=lake.digest(raw), raw_bytes=len(body),
                                      state="downloaded_validated" if complete else "failed_or_uncertain_no_replay",
                                      native_records=len(records), endpoint="x", received_at="2026-12-09T08:00:00+00:00"))
    return folder


def leg(product, code, volume, oi=1, match=1):
    return dict(varietyOrder=product, delivMonth=code, variety=product, volumn=volume, openInterest=oi, matchQtySum=match)


def subtotal(product, rows):
    return dict(varietyOrder=product, delivMonth="", variety="期权小计",
                **{k: sum(r[k] for r in rows) for k in ("volumn", "openInterest", "matchQtySum")})


def test_read_report_closes_sections_and_keeps_intact_prefix(tmp_path):
    lc = [leg("lc", "lc2702-C-80000", 5), leg("lc", "lc2702-P-80000", 2)]
    si = [leg("si", "si2702-C-9000", 1)]
    records = lc + [subtotal("lc", lc)] + si + [subtotal("si", si)]
    sections, closed, _material, _ = g.read_report(report(tmp_path, records), DAY)
    assert set(closed) == {"lc", "si"} and closed["lc"]["volume"] == 7 and len(sections["lc"]) == 2

    cut = tmp_path / "cut"
    sections, closed, _, _ = g.read_report(report(cut, records, complete=False, truncate=60), DAY)
    assert set(closed) == {"lc"} and "si2702-C-9000" in sections["si"]


def priced(strike, expiry, vol, forward):
    t = (expiry - DAY).days / 365
    spot = forward * math.exp(-CN_RATE * t)
    return (round(bs_price(spot, strike, t, CN_RATE, vol, True), 6), round(bs_price(spot, strike, t, CN_RATE, vol, False), 6))


def test_best_months_recovers_volatility_and_prefers_most_active_month():
    near, far = date(2027, 1, 8), date(2027, 2, 15)
    by_month = {}
    for expiry, volume, vol in ((near, 50, .30), (far, 10, .45)):
        rows = {}
        for k in (90, 100, 110):
            c, p = priced(k, expiry, vol, 100)
            rows[f"x{k}C{expiry.month}"] = (float(k), "C", c, volume)
            rows[f"x{k}P{expiry.month}"] = (float(k), "P", p, volume)
        by_month["SI", expiry] = rows
    choice = g.best_months(by_month, DAY)["SI"]
    assert choice["expiry"] == str(near) and choice["strike"] == 100.0
    assert abs(choice["iv"] - .30) < 1e-4 and choice["activity"] == 300


def legs():
    near, far = date(2027, 1, 8), date(2027, 2, 15)
    return near, far, {
        "a_C100": (near, 100.0, "C", 40), "a_P100": (near, 100.0, "P", 30),
        "a_C120": (near, 120.0, "C", 45), "a_P120": (near, 120.0, "P", 0),
        "b_C100": (far, 100.0, "C", 20), "b_P100": (far, 100.0, "P", 10),
    }


def test_selected_pair_accepts_unpairable_missing_call():
    near, far, eligible = legs()
    available = {"a_C100", "a_P100", "b_C100", "b_P100"}
    answer = dict(expiry=str(near), activity=70.0, pair=["a_C100", "a_P100"])
    by_month = {near: 115, far: 30}
    proof = g.selected_pair(answer, eligible, available, by_month)
    assert proof["missing"] == ["a_C120"] and proof["opposites"] == {"a_C120": "a_P120"}
    assert proof["activity_upper"] == 115 and proof["competing_upper"] == {str(far): 30}


def test_selected_pair_rejects_missing_leg_with_traded_opposite():
    near, far, eligible = legs()
    available = {"a_C100", "a_C120", "b_C100", "b_P100"}  # a_P100 missing, its call traded
    answer = dict(expiry=str(near), activity=85.0, pair=["a_C120", "a_P120"])
    assert g.selected_pair(answer, eligible, available, {near: 115, far: 30}) is None


def test_selected_pair_rejects_when_other_month_could_win():
    near, far, eligible = legs()
    available = {"a_C100", "a_P100", "b_C100", "b_P100"}
    answer = dict(expiry=str(near), activity=70.0, pair=["a_C100", "a_P100"])
    assert g.selected_pair(answer, eligible, available, {near: 115, far: 80}) is None


def test_selected_pair_requires_a_missing_leg_and_consistent_activity():
    near, far, eligible = legs()
    answer = dict(expiry=str(near), activity=70.0, pair=["a_C100", "a_P100"])
    assert g.selected_pair(answer, eligible, set(eligible), {near: 115, far: 30}) is None
    answer["activity"] = 69.0
    assert g.selected_pair(answer, eligible, {"a_C100", "a_P100", "b_C100", "b_P100"}, {near: 115, far: 30}) is None


def test_dictionary_prefix_delimits_sections(tmp_path):
    rows = [dict(contractId=f"{p}2702-C-{k}", varietyOrder=p, tradeType="1 ", unit=1, tick=1.0,
                 startTradeDate="20261101", endTradeDate="20270108") for p in ("lc", "ps", "si") for k in (1, 2)]
    body = json.dumps({"code": "0", "param": {"variety": [""], "trade_type": ["1"]}, "data": rows}, separators=(",", ":")).encode()[:-80]
    folder = tmp_path / "gfex-terms"
    folder.mkdir()
    (folder / "response.dat").write_bytes(body)
    from data_providers import lake
    save(folder / "result.json", dict(state="uncertain_preserved", http_status=200, raw_path=str(folder / "response.dat"),
                                      raw_sha256=lake.digest(folder / "response.dat"), raw_bytes=len(body),
                                      parameters={"variety": "", "trade_type": "1"},
                                      received_at="2026-12-09T08:17:41+00:00"))
    decoded, sections, *_ = g.dictionary_prefix(folder, DAY, "")
    assert sections == ["lc", "ps", "si"] and sections[:-1] == ["lc", "ps"]
    assert "si2702-C-2" not in decoded and len(decoded) == 5


class Reply:
    def __init__(self, status, body, fail=False):
        self.status_code, self.content, self.headers, self.fail = status, body, {"Date": "x"}, fail

    def iter_content(self, size):
        yield self.content
        if self.fail:
            import requests
            raise requests.exceptions.ChunkedEncodingError("cut")

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


class Client:
    def __init__(self, reply):
        self.reply, self.calls = reply, []

    def post(self, url, **kw):
        self.calls.append(url)
        return self.reply

    def get(self, url, **kw):
        self.calls.append(url)
        return self.reply


def test_post_once_keeps_partial_bytes_and_never_reissues(tmp_path):
    client = Client(Reply(200, b'{"code":"0","data":[{"a"', fail=True))
    claim = tmp_path / "claims" / "k.json"
    folder = tmp_path / "terms" / "ps"
    result = g._post_once(client, folder, "http://example.invalid", {"variety": "ps"}, claim=claim)
    assert result["state"] == "transport_incomplete" and result["error_type"] == "ChunkedEncodingError"
    assert result["raw_bytes"] > 0 and (folder / "request.json").is_file() and claim.is_file()
    again = g._post_once(client, folder, "http://example.invalid", {"variety": "ps"}, claim=claim)
    assert again == result and len(client.calls) == 1
    other = g._post_once(client, tmp_path / "terms" / "other", "http://example.invalid", {}, claim=claim)
    assert other["state"] == "previously_claimed" and len(client.calls) == 1


def test_capture_sina_writes_receipt_and_claim_before_the_call(tmp_path):
    seen = {}

    class Probe(Client):
        def get(self, url, **kw):
            seen["receipt"] = json.loads((tmp_path / "s" / "receipt.json").read_text())["status"]
            seen["claim"] = (tmp_path / "claim.json").is_file()
            return super().get(url, **kw)

    client = Probe(Reply(200, sina_body([{"o": "1", "h": "1", "l": "1", "c": "1", "v": "2", "d": "2026-12-09"}])))
    item = dict(symbol="si2702C9000", url="http://example.invalid/?symbol=si2702C9000")
    record = g._capture_sina(client, item, tmp_path / "s", tmp_path / "claim.json", DAY)
    assert seen == {"receipt": "in_flight", "claim": True}
    assert record["status"] == "retained" and record["latest"] == "2026-12-09" and record["rows"] == 1
    with pytest.raises(FileExistsError):
        g._capture_sina(client, item, tmp_path / "s", tmp_path / "claim.json", DAY)


def test_output_lane_records_publication_paths(tmp_path):
    lane = g.OutputLane(tmp_path / "scratch", "lane", "r1", publish_root=tmp_path / "session")
    evidence = lane.evidence("plan.json", {"a": 1})
    record = lane.receipt("cn", datasource_tag="t", provider="p", receipt_path=evidence)
    assert record["original_receipt_path"] == str(tmp_path / "session" / "lane" / "plan.json")
    assert evidence.is_file() and lane.count("cn", "source_receipts") == 1 and lane.count("cn", "option_bars") == 0


def test_official_series_iv_scales_percent_and_rejects_out_of_range(tmp_path):
    from data_providers import lake
    for ds, rows in ((DAY, [dict(seriesId="si2702", varietyId="si", hisVolatility=13.5),
                            dict(seriesId="lc2701", varietyId="lc", hisVolatility=None)]),
                     (date(2026, 12, 8), [])):
        folder = tmp_path / g.PROBES / f"gfex-series-volatility-{ds}"
        folder.mkdir(parents=True)
        raw = folder / "response.dat"
        raw.write_text(json.dumps({"code": "0", "param": {"trade_date": [f"{ds:%Y%m%d}"]}, "data": rows}))
        save(folder / "result.json", dict(state="retained_original", endpoint=g.SERIES_URL, raw_path=str(raw),
                                          raw_sha256=lake.digest(raw), parameters={"trade_date": f"{ds:%Y%m%d}"},
                                          received_at="2026-12-09T09:08:05+00:00"))
    lane = g.derive_official_series_iv(DAY, tmp_path, "r1", days=[date(2026, 12, 8), DAY],
                                       clock=datetime(2026, 12, 9, 10, tzinfo=UTC))
    [row] = lane.rows["history", "iv_observations_v2"]
    assert row[:2] == ("CN:GFEX:SI2702", "SI2702") and row[8] == float(Decimal("13.5") / 100)
    assert lane.count("history", "source_receipts") == 1
    assert lane.status["rejected"][0]["contract"] == "LC2701"
    assert lane.status["days"]["2026-12-08"] == "unavailable_or_empty"
