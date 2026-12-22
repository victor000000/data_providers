"""Synthetic tests for the DCE daily-close module (no network, no runtime stores)."""
import json
import math
from contextlib import nullcontext
from datetime import date

import pytest

from data_providers import lake
from data_providers.jobs.cn_daily import dce

SESSION = date(2026, 12, 9)


def option_body(rows):
    return ("/*<script>*/\nvar _option_daily=(" + json.dumps(rows) + ");").encode()


def futures_body(rows):
    return ("var _daily=(" + json.dumps(rows) + ");").encode()


class Reply:
    def __init__(self, status, content, url=None, headers=None):
        self.status_code, self.content, self.url, self.headers = status, content, url, headers or {}


class Client:
    """Records calls and checks that the request receipt precedes each call."""

    def __init__(self, replies, before=None):
        self.replies, self.before, self.calls = list(replies), before, []

    def get(self, url, params=None, **kw):
        if self.before:
            self.before(url, params)
        self.calls.append((url, params))
        status, body = self.replies.pop(0)
        full = url + ("?" + "&".join(f"{k}={v}" for k, v in params.items()) if params else "")
        return Reply(status, body, full)


def item(symbol, product="CS", strike=2400.0, side="C"):
    url = dce.option_url(symbol)
    return dict(symbol=symbol, product=product, expiry="2026-12-16", strike=strike, side=side,
                endpoint=dce.OPTION_ENDPOINT, url=url, key=dce.option_key(url, SESSION))


def test_parsers_and_urls(tmp_path):
    raw = tmp_path / "o.dat"
    raw.write_bytes(option_body([dict(d="2026-12-09", o="1", h="2", l="1", c="1.5", v="3")]))
    assert dce.option_bars(raw)[0]["c"] == "1.5"
    raw.write_bytes(b"var _option_daily=(null);")
    assert dce.option_bars(raw) == []
    fut = tmp_path / "f.raw"
    fut.write_bytes(futures_body([dict(d="2026-12-09", o="1", h="2", l="1", c="2", v="5", p="7", s="2")]))
    assert dce.futures_bars(fut)[0]["v"] == "5"
    assert dce.option_url("a2701C4900").endswith("getOptionDayline?symbol=a2701C4900")
    assert dce.option_key("u", SESSION) == dce.option_key("u", "2026-12-09")


def test_chosen_iv_selects_atm_pair_and_rejects_far_forward():
    t = 7 / 365
    spot = 2400 * math.exp(-.02 * t)
    call = dce.bs_price(spot, 2400.0, t, .02, .2, True)
    put = dce.bs_price(spot, 2400.0, t, .02, .2, False)
    groups = {("CS", SESSION, date(2026, 12, 16), 2400.0): {"C": (call, 10, "c"), "P": (put, 12, "p")}}
    [choice] = dce.chosen_iv(groups)
    assert choice["product"] == "CS" and choice["activity"] == 22 and abs(choice["iv"] - .2) < 1e-6
    # The December 9 J pattern: traded pairs only at strikes >10% below the parity forward.
    far = {("J", SESSION, date(2026, 12, 16), 1900.0): {"C": (274.6, 6, "c"), "P": (0.7, 49, "p")}}
    assert dce.chosen_iv(far) == []


def test_session_outcomes_record_every_registered_product(tmp_path):
    root = tmp_path
    (root / "screener-iv-dce-fixed").mkdir()
    (root / "screener-iv-dce-fixed/status.json").write_text(json.dumps(dict(
        accepted_by_product={"CS": 1},
        unfilled=[dict(product="J", day="2026-12-09", reason="no eligible positive common traded pair")])))
    (root / "screener-iv-dce-adaptive").mkdir()
    (root / "screener-iv-dce-adaptive/status.json").write_text(json.dumps(dict(
        accepted_by_product={"EB": 1, "BZ": 1},
        held=[dict(product="A", day="2026-12-09", reason=dce.UNAVAILABLE)])))
    out = dce.session_outcomes(root, SESSION)
    assert set(out) == set(dce.REGISTERED) and len(out) == 20
    assert out["J"] == dict(state="held", reasons=[dict(lane="screener-iv-dce-fixed",
                                                        reason="no eligible positive common traded pair")])
    assert out["CS"]["tag"] == dce.SAMPLED_IV and out["BZ"]["tag"] == dce.SAMPLED_IV
    assert out["EB"]["tag"] == dce.RETAINED_IV
    assert out["A"]["state"] == "held" and out["V"] == dict(state="not_addressed")


def test_derivation_receipts_are_written_once_then_verified(tmp_path):
    path = tmp_path / "lane/selection.json"
    dce._keep(path, dict(choices=[1], evidence=[[1, "a"], [2, "b"]], utc="x"))
    before = path.read_bytes()
    dce._keep(path, dict(choices=[1], evidence=[[2, "b"], [1, "a"]], utc="y"), unordered=("evidence",))
    assert path.read_bytes() == before
    with pytest.raises(ValueError):
        dce._keep(path, dict(choices=[2], evidence=[], utc="x"))


def test_strike_step_and_delivery_months():
    pairs = [(5200.0, "c", "p"), (5400.0, "c", "p"), (5500.0, "c", "p"), (5700.0, "c", "p")]
    assert dce.strike_step(pairs) == 100.0
    # 2701 options expire in December 2026; k=1..3 are the January..March 2027 deliveries.
    assert [dce._add_month(date(2026, 12, 16), k) for k in (1, 2, 3)] == \
        [date(2027, 1, 1), date(2027, 2, 1), date(2027, 3, 1)]


def test_acquire_options_request_first_retain_failures_and_stop(tmp_path):
    home, folder = tmp_path / "home", tmp_path / "root/dce"
    claims = home.joinpath(*dce.OPTION_CLAIMS)
    items = [item("cs2701C2400"), item("cs2701P2400", side="P"), item("cs2701C2450", strike=2450.0),
             item("cs2701P2450", side="P", strike=2450.0)]
    claims.mkdir(parents=True)
    (claims / (items[0]["key"] + ".json")).write_text("{}")  # protected by a global claim

    def before(url, params):
        symbol = url.rsplit("=", 1)[1]
        rec = json.loads((folder / symbol / "receipt.json").read_text())
        assert rec["status"] == "in_flight" and rec["target_session"] == "2026-12-09"
        assert (claims / (rec["key"] + ".json")).exists()

    client = Client([(500, b"oops"), (429, b"slow down")], before)
    out = dce.acquire_options(home, tmp_path / "root", SESSION, items, folder, client=client)
    assert out == {"cs2701C2400": "protected", "cs2701P2400": "http_failure", "cs2701C2450": "http_failure"}
    assert len(client.calls) == 2  # 429 stops the remaining item, which stays unissued
    rec = json.loads((folder / "cs2701P2400/receipt.json").read_text())
    assert rec["raw_sha256"] == lake.digest(folder / "cs2701P2400/response.dat") and rec["finished_utc"]
    again = dce.acquire_options(home, tmp_path / "root", SESSION, items[:3], folder, client=Client([]))
    assert set(again.values()) == {"protected"}


def test_acquire_future_is_never_reissued(tmp_path):
    path = tmp_path / "native/A2701.json"
    path.parent.mkdir()
    seen = []
    client = Client([(200, futures_body([]))],
                    lambda url, params: seen.append(path.with_suffix(".request.json").exists()))
    rec = dce.acquire_future(path, dce.FUTURES_ENDPOINT, dict(symbol="A2701", type="2026_12_09"), SESSION,
                             client=client)
    assert seen == [True] and rec["status"] == "retained"
    assert rec["raw_sha256"] == lake.digest(path.with_suffix(".raw"))
    assert dce.acquire_future(path, dce.FUTURES_ENDPOINT, {}, SESSION, client=Client([]))["status"] == "protected"


def test_quotes_round_trip(tmp_path):
    folder = tmp_path / "quotes"
    fields = ["豆一2705", "150404"] + ["0"] * 6 + ["5274"] + ["0"] * 5 + ["36583"] + ["0", "0", "2026-12-09"]
    body = f'var hq_str_nf_A2705="{",".join(fields)}";\nvar hq_str_nf_A2707="";\n'.encode("gb18030")
    dce.acquire_quotes(tmp_path, SESSION, ["A2705", "A2707"], folder, client=Client([(200, body)]))
    quotes = dce.dated_quotes(folder, SESSION, ["A2705", "A2707"])
    assert quotes["A2705"]["close"] == 5274.0 and quotes["A2705"]["volume"] == 36583
    assert "day" not in quotes["A2707"]
    # The same batch is protected afterwards.
    assert set(dce.acquire_quotes(tmp_path, SESSION, ["A2705", "A2707"], folder, client=Client([])).values()) == {"protected"}


def write_future(folder, code, rows, status="retained"):
    raw = folder / f"{code}.raw"
    raw.write_bytes(futures_body(rows))
    rec = dict(endpoint=dce.FUTURES_ENDPOINT, params=dict(symbol=code, type="2026_12_09"), status=status,
               http_status=200, raw_path=str(raw), raw_sha256=lake.digest(raw),
               url=dce.FUTURES_ENDPOINT + "?symbol=" + code, finished="2026-12-09T08:00:00+00:00")
    (folder / f"{code}.json").write_text(json.dumps(rec))


def test_stage_futures_outcomes(tmp_path):
    root = tmp_path
    native = root / "dce-futures/native"
    native.mkdir(parents=True)
    (root / "dce-futures/plan.json").write_text(json.dumps(dict(
        target="2026-12-09", eligible=["A2701", "B2701", "C2701", "M2701", "Y2701"])))
    bar = dict(d="2026-12-09", o="5000", h="5100", l="4990", c="5050", v="12", p="100", s="5040")
    write_future(native, "A2701", [dict(bar, d="2026-12-08"), bar])
    write_future(native, "B2701", [dict(bar, v="0")])
    write_future(native, "C2701", [dict(bar, d="2026-12-08")])
    (native / "M2701.request.json").write_text("{}")
    lane = dce.stage_futures(tmp_path, root, SESSION, "release", out=tmp_path / "out")
    assert lane.status["states"] == {"A2701": "validated", "B2701": "reported_no_trades",
                                      "C2701": "unreported", "M2701": "protected_uncertain"}
    assert lane.status["unissued"] == ["Y2701"]
    [row] = lane.rows["cn", "futures_daily"]
    assert row[:4] == ("DCE", "A", "A2701", SESSION) and row[7] == 5050.0 and row[-1] == "sina_contract"
    assert len(lane.rows["cn", "futures_session_settlements"]) == 1


def test_stage_options_keeps_traded_session_bars(tmp_path, monkeypatch):
    root = tmp_path
    items = [item("cs2701C2400"), item("cs2701P2400", side="P")]
    (root / "dce").mkdir()
    (root / "dce/plan.json").write_text(json.dumps(dict(target="2026-12-09", days=["2026-12-09"], items=items)))
    bars = {"cs2701C2400": [dict(d="2026-12-08", o="9", h="9", l="9", c="9", v="1"),
                            dict(d="2026-12-09", o="0", h="0", l="0", c="9.5", v="11")],
            "cs2701P2400": [dict(d="2026-12-09", o="0", h="0", l="0", c="9.5", v="0")]}
    for it in items:
        folder = root / "dce" / it["symbol"]
        folder.mkdir()
        raw = folder / "response.dat"
        raw.write_bytes(option_body(bars[it["symbol"]]))
        (folder / "receipt.json").write_text(json.dumps(dict(
            it, target_session="2026-12-09", status="retained", raw_path=str(raw), raw_sha256=lake.digest(raw),
            finished_utc="2026-12-09T08:00:00+00:00")))
    proof = ("notice", date(2026, 11, 9), "r1", None, None, "series_expiry_notice_and_calendar")
    monkeypatch.setattr(dce, "_connect", lambda home, release: nullcontext())
    monkeypatch.setattr(dce, "_expiry_terms", lambda db, **kw: {s: (date(2026, 12, 16), *proof)
                                                                 for s in kw["contracts"]})
    lane = dce.stage_options(tmp_path, root, SESSION, "release", out=tmp_path / "out")
    [bar] = lane.rows["cn", "option_bars"]
    assert bar[1:3] == ("cs2701C2400", "cs2701") and bar[6] == SESSION
    assert bar[7:12] == (None, None, None, 9.5, 11.0)
    [evidence] = lane.rows["cn", "option_bar_expiry_evidence"]
    assert evidence[7] == date(2026, 12, 16) and evidence[-1] == "series_expiry_notice_and_calendar"
    [receipt] = lane.rows["cn", "source_receipts"]
    assert json.loads(receipt[4])["contract_ids"] == ["cs2701C2400"]


def test_roster_carries_the_parent_runs_stated_rosters(tmp_path):
    base = tmp_path / "var/maintenance"
    run = base / "market-catchup-cn-20261208"
    (run / "dce").mkdir(parents=True)
    (run / "final-verified-delivery.json").write_text(json.dumps(dict(release="R1")))
    (run / "dce/plan.json").write_text(json.dumps(dict(source_rosters=["fixed", "months"])))
    old = dict(item("cs2701C2400"), expiry="2026-11-17")
    (base / "fixed").mkdir()
    (base / "fixed/plan.json").write_text(json.dumps(dict(items=[item("cs2701C2400"), old | dict(symbol="x")])))
    (base / "months").mkdir()
    (base / "months/plan.json").write_text(json.dumps(dict(
        items=[item("a2701C4900", product="A", strike=4900.0)], main_series={"A": {}},
        months={"a2701": dict(product="A", expiry="2026-12-16"), "a2612": dict(product="A", expiry="2026-11-17")},
        chains={"a2701": {}, "a2612": {}})))
    ros = dce.roster(tmp_path, SESSION, "R1")
    assert sorted(ros["items"]) == ["a2701C4900", "cs2701C2400"]
    assert [i["symbol"] for i in ros["fixed"]] == ["cs2701C2400"]
    assert list(ros["months"]) == ["a2701"] and list(ros["chains"]) == ["a2701"] and ros["main_series"] == ["A"]
    with pytest.raises(LookupError):
        dce.parent_run(tmp_path, "other")


def test_stated_roster_replaces_the_parents_from_its_effective_session(tmp_path):
    base = tmp_path / "var/maintenance"
    run = base / "market-catchup-cn-20261216"
    (run / "dce").mkdir(parents=True)
    (run / "verified-delivery.json").write_text(json.dumps(dict(release="R1")))
    (run / "dce/plan.json").write_text(json.dumps(dict(source_rosters=["old"])))
    (base / "dce-option-rosters").mkdir()
    for day, name in (("2026-12-17", "new"), ("2027-01-19", "later")):
        (base / "dce-option-rosters" / f"{day}.json").write_text(
            json.dumps(dict(effective_from=day, source_rosters=[name])))
    assert dce.stated_rosters(tmp_path, date(2026, 12, 16), "R1") == ["old"]
    assert dce.stated_rosters(tmp_path, date(2026, 12, 17), "R1") == ["new"]
    assert dce.stated_rosters(tmp_path, date(2027, 1, 18), "R1") == ["new"]
    assert dce.stated_rosters(tmp_path, date(2027, 1, 19), "R1") == ["later"]


def test_parent_run_follows_release_parents_to_the_last_cn_delivery(tmp_path, monkeypatch):
    base = tmp_path / "var" / "maintenance"
    for name, record, release in (("market-catchup-cn-20261208-us-20261207", "final-verified-delivery.json", "C8"),
                                  ("market-catchup-cn-20261209", "verified-delivery.json", "C9")):
        (base / name).mkdir(parents=True)
        (base / name / record).write_text(json.dumps(dict(release=release)))
    (base / "market-catchup-cn-20261208-us-20261207" / "verified-delivery.json").write_text(json.dumps(dict(release="C8")))
    parents = {"US10": "TRADES", "TRADES": "C9", "C9": "C8", "C8": None}

    class Release:
        def __init__(self, home, rid):
            if rid not in parents:
                raise FileNotFoundError(rid)
            self.manifest = dict(parent=parents[rid])

    monkeypatch.setattr(dce.lake, "Release", Release)
    assert dce.parent_run(tmp_path, "US10").name == "market-catchup-cn-20261209"
    assert dce.parent_run(tmp_path, "C8").name == "market-catchup-cn-20261208-us-20261207"
    with pytest.raises(LookupError):
        dce.parent_run(tmp_path, "unknown")
