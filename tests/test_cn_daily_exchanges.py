import json
from datetime import UTC, date, datetime

import pytest

from data_providers.jobs.cn_daily import exchanges as ex
from data_providers.jobs.cn_daily import run

SESSION = date(2026, 12, 10)


class Reply:
    def __init__(self, body, status=200, headers=None):
        self.body, self.status_code, self.headers = body, status, headers or {}

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def iter_content(self, size):
        yield self.body


class Client:
    def __init__(self, bodies):
        self.bodies, self.calls = bodies, []

    def get(self, url, **kw):
        self.calls.append(url)
        return self.bodies(url)

    def post(self, url, data=None, **kw):
        self.calls.append((url, tuple(sorted(data.items()))))
        return self.bodies((url, data["trade_type"]))


def gfex_body(kind):
    return json.dumps({"code": "0", "param": {"trade_date": ["20261210"], "trade_type": [kind]},
                       "data": [{"x": 1}]}).encode()


@pytest.fixture
def venue_env(tmp_path, monkeypatch):
    monkeypatch.setattr(ex, "published_endpoints", lambda *a: set())
    return tmp_path / "home", tmp_path / "home" / "var" / "maintenance" / "market-catchup-cn-20261210"


def test_endpoints_follow_the_session_date():
    assert ex.endpoint("cffex", SESSION)[0] == "http://www.cffex.com.cn/sj/hqsj/rtj/202612/10/20261210_1.csv"
    assert ex.endpoint("shfe-master", SESSION)[0].endswith("/option/ContractBaseInfo20261210.dat")
    assert ex.endpoint("gfex-options", SESSION)[1] == {"trade_date": "20261210", "trade_type": "1"}


def test_gfex_lanes_are_retained_and_validated(venue_env):
    home, root = venue_env
    (home / "var" / "maintenance").mkdir(parents=True)
    client = Client(lambda key: Reply(gfex_body(key[1])))
    status = ex.acquire_venue(home, root, SESSION, "gfex", "parent", client=client)
    assert [i["state"] for i in status["items"]] == ["downloaded_validated"] * 2
    note = run.read(root / "gfex" / "2026-12-10" / "gfex-options" / "result.json")
    assert note["native_records"] == 1 and note["raw_sha256"]
    # A second run never reissues a retained lane.
    again = ex.acquire_venue(home, root, SESSION, "gfex", "parent", client=Client(lambda k: 1 / 0))
    assert [i["state"] for i in again["items"]] == ["protected"] * 2


def test_failed_lane_keeps_bytes_and_is_not_replayed(venue_env):
    home, root = venue_env
    (home / "var" / "maintenance").mkdir(parents=True)
    client = Client(lambda key: Reply(b'{"code": "1"}' if key[1] == "0" else gfex_body("1")))
    status = ex.acquire_venue(home, root, SESSION, "gfex", "parent", client=client)
    states = {i["lane"]: i["state"] for i in status["items"]}
    assert states == {"gfex-futures": "failed_or_uncertain_no_replay", "gfex-options": "downloaded_validated"}
    failed = run.read(root / "gfex" / "2026-12-10" / "gfex-futures" / "result.json")
    assert failed["error_type"] == "AssertionError" and failed["raw_bytes"] == len(b'{"code": "1"}')
    assert run.read(root / "gfex" / "2026-12-10" / "gfex-futures" / "request.json")["semantic_key"]


def test_published_receipt_and_global_claim_protect_lanes(venue_env, monkeypatch):
    home, root = venue_env
    (home / "var" / "maintenance").mkdir(parents=True)
    url, params = ex.endpoint("czce-futures", SESSION)
    key, _ = ex.semantic_key(url, params, SESSION)
    claim = home / "var" / "locks" / "czce-dated-futures-claims" / f"{key}.json"
    claim.parent.mkdir(parents=True)
    claim.write_text("{}")
    monkeypatch.setattr(ex, "published_endpoints",
                        lambda *a: {ex.endpoint("czce-options", SESSION)[0]})
    client = Client(lambda url: Reply(b"<x/>", headers={}))
    status = ex.acquire_venue(home, root, SESSION, "czce", "parent", client=client)
    states = {i["lane"]: i["state"] for i in status["items"]}
    assert states["czce-futures"] == states["czce-options"] == "protected"
    assert client.calls == [ex.endpoint("czce-option-reference", SESSION)[0]]


def test_session_must_have_closed():
    run.assert_closed(SESSION, datetime(2026, 12, 10, 7, 0, tzinfo=UTC))
    with pytest.raises(RuntimeError):
        run.assert_closed(SESSION, datetime(2026, 12, 10, 6, 59, tzinfo=UTC))


def test_czce_validation_checks_title_date():
    body = "郑州商品交易所期货每日行情表(2026-12-10)\n合约代码|昨结算|今结算\nAP601|1|2\n总计|||\n".encode()
    assert ex.validate("czce-futures", body, SESSION) == 2
    with pytest.raises(AssertionError):
        ex.validate("czce-futures", body.replace(b"12-10", b"12-09"), SESSION)
