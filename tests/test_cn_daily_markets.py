import json
from datetime import date, datetime
from decimal import Decimal

import pytest
import requests

from data_providers import lake
from data_providers.jobs.cn_daily import markets as mk
from data_providers.jobs.cn_daily import run
from data_providers.jobs.cn_daily.stage import Lane

SESSION = date(2026, 12, 10)
NONE = ({}, {}, {})


def retain(folder, body, **extra):
    folder.mkdir(parents=True)
    raw = folder / "response.dat"
    raw.write_bytes(body)
    run.save(folder / "result.json", dict(state="downloaded_validated", http_status=200, endpoint="https://x/" + folder.name,
                                          raw_path=str(raw), raw_bytes=len(body), raw_sha256=lake.digest(raw),
                                          received_at="2026-12-10T08:00:00+00:00", **extra))


def status(root, venue, release="parent"):
    (root / venue).mkdir(parents=True, exist_ok=True)
    run.save(root / venue / "status.json", dict(release=release))


def gfex_row(code, **values):
    product = code[:2]
    row = dict(varietyOrder=product, delivMonth=code, open="10", high="12", low="9", close="11", clearPrice="11.5",
               volumn="3", openInterest="7", lastClear="10", delta="0.4")
    row.update(values)
    return row


def gfex_daily(kind, rows):
    return json.dumps({"code": "0", "param": {"trade_date": ["20261210"], "trade_type": [kind]},
                       "data": rows}).encode()


def term(code, start="20261101", end="20261225"):
    return {"tradeType": "1 ", "varietyOrder": code[:2], "contractId": code, "unit": 1, "tick": 5.0,
            "startTradeDate": start, "endTradeDate": end}


def test_czce_rows_follow_the_dated_report_and_reference(tmp_path):
    root = tmp_path / "root"
    status(root, "czce")
    dest = root / "czce" / "2026-12-10"
    header = "合约代码|昨结算|今开盘|最高价|最低价|今收盘|今结算|成交量(手)|持仓量|DELTA|隐含波动率"
    futures = "\n".join(["郑州商品交易所期货每日行情表(2026-12-10)", header,
                         "SR701|5000|5010|5020|5000|5015|5012|100|900||", "总计|||||||100|900||"])
    options = "\n".join(["郑州商品交易所期权每日行情表(2026-12-10)", header,
                         "SR701C5000|80|81|90|80|85|86|4|20|1.5|0.21", "总计|||||||4|20||"])
    reference = ("<Contracts><Contract><CtrCd>SR701C5000</CtrCd><PrdCd>SR</PrdCd><StrikePx>5,000</StrikePx>"
                 "<CallPutTp>看涨</CallPutTp><ExpiryDt>2026-12-11</ExpiryDt><FrstTrdDt>2026-10-01</FrstTrdDt>"
                 "<LstTrdDt>2026-12-11</LstTrdDt><TckVal>10元</TckVal><TckSz>1元/吨</TckSz></Contract></Contracts>")
    retain(dest / "czce-futures", futures.encode("utf-8-sig"))
    retain(dest / "czce-options", options.encode("utf-8-sig"))
    retain(dest / "czce-option-reference", reference.encode())
    lane = mk.fill(Lane(tmp_path / "out", "czce", "parent"), root, SESSION, "czce", NONE)
    assert lane.rows["cn", "futures_daily"] == [("CZCE", "SR", "SR701", SESSION, Decimal(5010), Decimal(5020),
                                                 Decimal(5000), Decimal(5015), Decimal(5012), Decimal(100),
                                                 Decimal(900), "czce_official_daily")]
    assert lane.rows["cn", "futures_session_settlements"][0][5:7] == (Decimal(5012), "今结算")
    (bar,) = lane.rows["cn", "option_bars"]
    # Source delta outside [-1, 1] is dropped from the bar but counted; IV is the native value.
    assert bar[3] == date(2026, 12, 11) and bar[17] == Decimal("0.21") and bar[18] is None
    assert lane.notes[mk.DELTA_NOTE] == 1
    (snapshot,) = lane.rows["cn", "option_contract_snapshots"]
    assert snapshot[11] == 10 and snapshot[19] == "czce_official_option_reference"
    (evidence,) = lane.rows["cn", "option_bar_expiry_evidence"]
    assert evidence[-1] == "same_session" and evidence[9] == SESSION
    assert len(lane.rows["cn", "source_receipts"]) == 3
    assert len(lane.rows["cn", "option_session_settlements"]) == 1


def gfex_root(tmp_path, options, terms):
    root = tmp_path / "root"
    status(root, "gfex")
    dest = root / "gfex" / "2026-12-10"
    retain(dest / "gfex-futures", gfex_daily("0", [gfex_row("si2701", delivMonth="2701"), gfex_row("ps2701", delivMonth="2701")]))
    retain(dest / "gfex-options", gfex_daily("1", options))
    if terms is not None:
        for product, items in terms.items():
            body = json.dumps({"code": "0", "param": {"variety": [product], "trade_type": ["1"]}, "data": items}).encode()
            retain(root / "gfex-product-terms" / product, body, report_day="2026-12-10")
        run.save(root / "gfex-product-terms" / "status.json",
                 dict(session="2026-12-10", outcomes={p: "downloaded_validated" for p in terms}, unissued=[]))
    return root


def test_gfex_expiries_come_from_the_dated_dictionary_or_stay_unverified(tmp_path):
    options = [gfex_row("si2701-C-5000", open="0", high="0", low="0"), gfex_row("ps2701-P-40000"),
               gfex_row("ps2701-C-45000")]
    root = gfex_root(tmp_path, options, {"si": [term("si2701-C-5000")]})
    proven = {("GFEX", "ps2701-C-45000"): (SESSION, ("tag", date(2026, 12, 1), "rid", None, None, "same_session"))}
    lane = mk.fill(Lane(tmp_path / "out", "gfex", "parent"), root, SESSION, "gfex", ({}, {}, proven))
    bars = {b[1]: b for b in lane.rows["cn", "option_bars"]}
    assert bars["si2701-C-5000"][3] == date(2026, 12, 25) and bars["si2701-C-5000"][7:10] == (None, None, None)
    assert bars["ps2701-P-40000"][3] is None and lane.notes[mk.UNVERIFIED_NOTE] == 1
    assert bars["ps2701-C-45000"][3] == SESSION
    methods = {e[1]: e[-1] for e in lane.rows["cn", "option_bar_expiry_evidence"]}
    assert methods == {"si2701-C-5000": "same_session", "ps2701-C-45000": "reported_expiry_boundary"}
    assert [r[0] for r in lane.rows["cn", "futures_daily"]] == ["GFEX", "GFEX"]
    # futures + options + one product dictionary
    assert len(lane.rows["cn", "source_receipts"]) == 3


def test_release_mismatch_is_refused(tmp_path):
    root = gfex_root(tmp_path, [gfex_row("si2701-C-5000")], None)
    with pytest.raises(AssertionError):
        mk.fill(Lane(tmp_path / "out", "gfex", "other"), root, SESSION, "gfex", NONE)


def test_missing_lanes_stage_nothing(tmp_path):
    root = tmp_path / "root"
    status(root, "shfe")
    lane = mk.fill(Lane(tmp_path / "out", "shfe", "parent"), root, SESSION, "shfe", NONE)
    assert not lane.rows


def incomplete(folder, body, scope, cut):
    folder.mkdir(parents=True)
    raw = folder / "response.dat"
    raw.write_bytes(body[:cut])
    run.save(folder / "result.json", dict(state="uncertain_preserved", http_status=200, parameters=dict(variety=scope, trade_type="1"),
                                          raw_path=str(raw), raw_bytes=cut, raw_sha256=lake.digest(raw),
                                          received_at="2026-12-10T08:00:00+00:00"))


def test_complete_section_of_a_truncated_dictionary_attaches_expiries(tmp_path):
    options = [gfex_row("ps2701-P-40000"), gfex_row("si2701-C-5000")]
    root = gfex_root(tmp_path, options, {"si": [term("si2701-C-5000"), term("si2701-C-6000")]})
    whole = [term("ps2701-P-40000"), term("si2701-C-5000"), term("si2701-C-6000")]
    body = json.dumps({"code": "0", "param": {"variety": [""], "trade_type": ["1"]}, "data": whole}, separators=(",", ":")).encode()
    incomplete(root / "gfex-terms", body, "", len(body) - 30)
    own = json.dumps({"code": "0", "param": {"variety": ["ps"], "trade_type": ["1"]}, "data": whole[:1]}, separators=(",", ":")).encode()
    incomplete(root / "gfex-product-terms" / "ps", own, "ps", len(own) - 1)
    run.save(root / "gfex-product-terms" / "status.json",
             dict(session="2026-12-10", outcomes={"ps": "transport_incomplete", "si": "downloaded_validated"}, unissued=[]))
    lane = mk.fill(Lane(tmp_path / "out", "gfex", "parent"), root, SESSION, "gfex", NONE)
    assert lane.notes[mk.UNVERIFIED_NOTE] == 1
    assert mk.section_expiries(lane, root, SESSION) == {"ps": ["ps2701-P-40000"]}
    assert all(b[3] == date(2026, 12, 25) for b in lane.rows["cn", "option_bars"])
    assert lane.notes[mk.UNVERIFIED_NOTE] == 0
    # The attached product keeps its bar only; its evidence belongs to the dictionary-sections lane.
    assert {e[1] for e in lane.rows["cn", "option_bar_expiry_evidence"]} == {"si2701-C-5000"}


class Reply:
    def __init__(self, body, fail=False):
        self.body, self.fail, self.status_code = body, fail, 200

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def iter_content(self, size):
        yield self.body
        if self.fail:
            raise requests.exceptions.ChunkedEncodingError("cut")


class Client:
    def __init__(self, reply):
        self.reply, self.calls = reply, []

    def post(self, url, data=None, **kw):
        self.calls.append(data["variety"])
        return self.reply(data["variety"])


def test_gfex_terms_fall_back_per_product_and_never_replay(tmp_path, monkeypatch):
    home = tmp_path / "home"
    (home / "var" / "maintenance").mkdir(parents=True)
    root = home / "var" / "maintenance" / "market-catchup-cn-20261210"
    retain(root / "gfex" / "2026-12-10" / "gfex-options", gfex_daily("1", [gfex_row("si2701-C-5000")]))
    monkeypatch.setattr(mk, "_published_terms", lambda *a: False)
    stamp = int(datetime(2026, 12, 10, 16, tzinfo=run.SHANGHAI).timestamp() * 1000)

    def reply(variety):
        data = [term("si2701-C-5000")]
        body = json.dumps({"code": "0", "time": stamp, "param": {"variety": [variety], "trade_type": ["1"]},
                           "data": data}).encode()
        return Reply(body, fail=variety == "")

    client = Client(reply)
    clock = datetime(2026, 12, 10, 17, tzinfo=run.SHANGHAI)
    result = mk.acquire_gfex_terms(home, root, SESSION, "parent", client=client, clock=clock)
    assert client.calls == ["", "si"] and result["outcomes"] == {"si": "downloaded_validated"}
    whole = run.read(root / "gfex-terms" / "result.json")
    assert whole["state"] == "uncertain_preserved" and whole["error_type"] == "ChunkedEncodingError"
    assert whole["raw_bytes"] > 0 and (root / "gfex-terms" / "request.json").is_file()
    assert mk.gfex_term_sources(root, SESSION) == [root / "gfex-product-terms" / "si"]
    again = Client(lambda v: 1 / 0)
    mk.acquire_gfex_terms(home, root, SESSION, "parent", client=again, clock=clock)
    assert again.calls == []
