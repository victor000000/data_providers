"""Synthetic checks of the CN daily ETF family: selections, publication lag, receipts, parsers."""
import json
import zlib
from datetime import date
from decimal import Decimal
from hashlib import sha256

import pytest

from data_providers import lake
from data_providers.jobs.cn_daily import etf

SESSION = date(2026, 12, 9)
DS = str(SESSION)


def put(path, obj):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(obj))
    return path


def sse_row(code, sec, iv, delta):
    return dict(CONTRACT_ID=code, SECURITY_ID=sec, IMPLC_VOLATLTY=iv, DELTA_VALUE=delta)


# ---------------------------------------------------------------- selection methods

def test_scheduled_is_fourth_wednesday():
    assert etf.scheduled("510050C2612M02900") == date(2026, 12, 23)
    assert etf.scheduled("510050P2701M03000") == date(2027, 1, 27)
    assert etf.scheduled("510050C2612A02751") is None


def test_sse_select_prefers_nearest_30_days_then_delta_pair():
    native = [
        sse_row("510050C2612M02900", "1", "0.150", "0.550"), sse_row("510050P2612M02900", "2", "0.170", "-0.450"),
        sse_row("510050C2612M03000", "3", "0.120", "0.480"), sse_row("510050P2612M03000", "4", "0.140", "-0.520"),
        sse_row("510050C2701M03000", "5", "0.200", "0.500"), sse_row("510050P2701M03000", "6", "0.200", "-0.500"),
    ]
    picked, = etf.sse_select(native, SESSION, [date(2026, 12, 23), date(2027, 1, 27)], products=["510050"])
    assert picked["expiry"] == "2026-12-23" and picked["strike"] == 3.0
    assert picked["contracts"] == ["510050C2612M03000", "510050P2612M03000"]
    assert picked["iv"] == pytest.approx(0.13) and picked["days_from_target"] == 16 and picked["eligible_pairs"] == 3


def test_szse_greek_inference_selects_pair_and_keeps_interval():
    def row(code, contract, delta):
        return ("159901", contract, code, "name", Decimal(delta), Decimal("-0.100"), Decimal("2.000"),
                Decimal("0.300"), Decimal("0.100"))
    rows = [row("159901C2612M002700", "90000001", "0.500"), row("159901P2612M002700", "90000002", "-0.500")]
    choice, = etf.szse_eligibles(rows, [date(2026, 12, 23)], SESSION, products=("159901",))
    expected = (1 / (2 * 3.141592653589793)) / (2.0 * 0.3)
    assert choice["iv"] == pytest.approx(expected, rel=1e-12)
    assert choice["rounding_iv_low"] < choice["iv"] < choice["rounding_iv_high"]
    assert set(choice["legs"]) == {"C", "P"} and choice["expiry"] == "2026-12-23"
    assert etf.infer(0.95, 2.0, 0.3, True) is None


# ---------------------------------------------------------------- publication lag

def test_issue_edition_is_content_derived():
    sse = json.dumps({"result": [{"TRADE_DATE": DS, "CONTRACT_ID": "x"}]}).encode()
    edition, observed, quantity, _ = etf.issue_edition("sse", sse)
    assert observed == {DS} and quantity == 1 and etf.issue_edition("sse", sse)[0] == edition
    other = json.dumps({"result": [{"TRADE_DATE": DS, "CONTRACT_ID": "y"}]}).encode()
    assert etf.issue_edition("sse", other)[0] != edition
    szse = json.dumps([{"metadata": {"catalogid": "option_hyfxzb", "subname": "", "recordcount": "0"},
                        "data": [], "error": None}]).encode()
    edition, observed, quantity, data = etf.issue_edition("szse", szse)
    assert observed == set() and quantity == 0 and data == []
    assert etf.issue_lane("szse", edition) == "szse-posted-issue-recovery-" + edition


def test_posted_request_never_reuses_the_early_key():
    params = dict(SHOWTYPE="xlsx", CATALOGID="option_hyfxzb", TABKEY="tab1", txtSearchDate=DS)
    early = etf.semantic_key(etf.SZSE_REPORT, params)
    assert etf.posted_key(etf.SZSE_REPORT, params, "a" * 64) != early
    assert etf.posted_key(etf.SZSE_REPORT, params, "a" * 64) != etf.posted_key(etf.SZSE_REPORT, params, "b" * 64)


def test_publication_state_walks_the_recorded_steps(tmp_path):
    root = tmp_path / "session"
    assert etf.publication_state(root, SESSION, "sse")["next"] == "acquire_dated_risk"
    early = put(root / "screener-sse-risk" / DS / "sse-risk" / "result.json", dict(state="empty_no_replay"))
    assert etf.publication_state(root, SESSION, "sse")["state"] == "early_report_empty"
    put(root / "sse-risk-publication-control" / "result.json", dict(state="retained_body"))
    assert etf.publication_state(root, SESSION, "sse")["next"] == "derive_publication_control"
    status = put(root / "sse-risk-publication-control" / "status.json", dict(positive_publication=False))
    assert etf.publication_state(root, SESSION, "sse") == dict(state="control_empty", evidence=str(status),
                                                              next="acquire_latest_issue")
    put(status, dict(positive_publication=True))
    assert etf.publication_state(root, SESSION, "sse")["next"] == "acquire_posted_report"
    put(root / "screener-sse-risk-posted" / DS / "sse-risk" / "result.json", dict(state="downloaded_validated"))
    assert etf.publication_state(root, SESSION, "sse")["state"] == "posted_report_retained"
    put(root / "sse-posted-issue-recovery-abc" / "normalized" / "stage.json",
        dict(artifacts={"history.iv_observations_v2": dict(rows=5)}))
    assert etf.publication_state(root, SESSION, "sse")["state"] == "registered_selections_staged"
    assert early.is_file()


# ---------------------------------------------------------------- acquisition protocol

class Reply:
    def __init__(self, status, body):
        self.status_code, self.body, self.headers = status, body, {"Date": "Wed, 09 Dec 2026 10:00:00 GMT"}

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def iter_content(self, size):
        yield self.body


class Client:
    def __init__(self, folder, status=200, body=b"{}", error=None):
        self.folder, self.status, self.body, self.error, self.calls = folder, status, body, error, []

    def request(self, method, url, **kwargs):
        # The request intent must be durable before the network call.
        if self.folder is not None:
            assert (self.folder / "request.json").is_file()
        self.calls.append((method, url, kwargs.get("params")))
        if self.error:
            raise self.error
        return Reply(self.status, self.body)


def test_fetch_once_records_intent_and_never_replays(tmp_path):
    folder, claim = tmp_path / "lane" / "x", tmp_path / "locks" / "k.json"
    client = Client(folder, status=503, body=b"busy")
    first = etf.fetch_once(client, folder, "https://example.invalid/r", {"a": 1}, claim=claim, key="k", day=DS)
    assert first["state"] == "protected_HTTP_response" and first["raw_sha256"] == sha256(b"busy").hexdigest()
    assert json.loads(claim.read_text())["request_path"] == str(folder / "request.json")
    again = etf.fetch_once(client, folder, "https://example.invalid/r", {"a": 1}, claim=claim, key="k", day=DS)
    assert again == first and len(client.calls) == 1
    other = tmp_path / "lane" / "y"
    held = etf.fetch_once(Client(other), other, "https://example.invalid/r", {"a": 1}, claim=claim, key="k")
    assert held["state"] == "protected_existing_request" and not other.exists()


def test_fetch_once_retains_failure_without_body(tmp_path):
    import requests
    folder = tmp_path / "lane"
    result = etf.fetch_once(Client(folder, error=requests.ConnectionError("down")), folder, "https://example.invalid/r",
                            {}, claim=tmp_path / "c.json", key="k")
    assert result["state"] == "protected_transport_failure" and result["error_type"] == "ConnectionError"
    assert json.loads((folder / "result.json").read_text())["state"] == "protected_transport_failure"


def test_latest_issue_is_one_claim_per_hour(tmp_path):
    from datetime import UTC, datetime
    home, root = tmp_path / "home", tmp_path / "root"
    clock = datetime(2026, 12, 9, 13, 15, tzinfo=UTC)
    body = json.dumps({"result": []}).encode()
    client = Client(None, body=body)
    first = etf.acquire_latest_issue(home, root, SESSION, "sse", client=client, clock=clock)
    assert first["state"] == "retained_original" and first["raw_sha256"] == sha256(body).hexdigest()
    assert etf.acquire_latest_issue(home, root, SESSION, "sse", client=client, clock=clock) == first
    assert len(client.calls) == 1
    claims = list((home / "var/locks/etf-dec09-latest-issue-checks/20261209T13").glob("*.json"))
    assert [c.stem for c in claims] == [etf.issue_key(etf.SSE_QUERY, first["parameters"])]


def test_baostock_capture_writes_receipt_before_call(tmp_path):
    class Sdk:
        def call(self, method, **params):
            assert (tmp_path / "lane" / "k.json").is_file()
            return b"frame", ["code"], [["sh.510050"]], "0"
    outcomes = etf.acquire_baostock(tmp_path, SESSION, client=Sdk(), name="lane",
                                    requests_=[("k", "query_daily_adjust_factor", {"date": DS})])
    meta = json.loads((tmp_path / "lane/k.json").read_text())
    assert outcomes == {"k": "0"} and meta["sha256"] == sha256(b"frame").hexdigest() and meta["provider_code"] == "0"
    assert json.loads((tmp_path / "lane/k.sdk.json").read_text()) == dict(fields=["code"], rows=[["sh.510050"]])


# ---------------------------------------------------------------- evidence notes and parsers

def test_note_reuses_identical_retained_evidence(tmp_path):
    root, out = tmp_path / "root", tmp_path / "out"
    lane = etf._new_lane(out, "lane", "release")
    retained = put(root / "lane" / "a.json", dict(x=1, utc="earlier"))
    assert etf.note(lane, root, "a.json", dict(x=1, utc="now")) == retained
    with pytest.raises(ValueError):
        etf.note(lane, root, "a.json", dict(x=2))
    assert etf.note(lane, root, "b.json", dict(y=1)) == out / "lane" / "b.json"


def test_flow_rows_checks_rights_and_ratio(tmp_path):
    rows = [dict(bddm=code, bdmc="n", cjl="30", rccjl="10", rpcjl="20", wpchyzs="300", wpcrchys="100",
                 wpcrphys="200", rcrpccb="200.00%") for code in etf.SZSE_PRODUCTS]
    payload = [dict(metadata=dict(catalogid="ysprdzb", tabkey="tab1", recordcount=str(len(rows)),
                                  conditions=[dict(name="txtQueryDate", defaultValue=DS)]), data=rows, error=None)]
    raw = tmp_path / "r.body"
    raw.write_bytes(json.dumps(payload).encode())
    receipt = put(tmp_path / "r.json", dict(url=etf.flow_endpoint("SZSE", DS), http_status=200, status="downloaded",
                                            bytes=raw.stat().st_size, raw_sha256=lake.digest(raw),
                                            received_at="2026-12-09T10:00:00+00:00"))
    result, envelope = etf.flow_rows("SZSE", DS, dict(receipt_path=str(receipt), raw_path=str(raw),
                                                      raw_sha256=lake.digest(raw)))
    assert len(result) == 4 and envelope["datasource_tag"] == "szse_official_etf_option_daily_totals"
    first = result[0]
    assert first[3:5] == (100, 200) and first[9:11] == (10, 20) and first[11] == 2 and first[12] == 2


def test_baostock_frame_decoder(tmp_path):
    fields = etf.BAOSTOCK_FIELDS
    record = [[DS, "sh.510050", "2.883", "2.894", "2.878", "2.891", "2.887", "450641220", "1301386227", "3", "1",
               "1"]]
    params = dict(code="sh.510050", fields=fields, start_date=DS, end_date=DS, frequency="d", adjustflag="3")
    body = "\x01".join(["0", "ok", "query_history_k_data_plus", "anonymous", "1", "10000",
                        json.dumps({"record": record}), params["code"], fields, DS, DS, "d", "3"])
    payload = zlib.compress(body.encode())
    frame = f"00.9.10\x0196\x01{len(payload):010d}".encode() + payload + b"\x011234<![CDATA[]]>\n"
    receipt = tmp_path / "raw-sh-510050.json"
    receipt.with_suffix(".body").write_bytes(frame)
    put(receipt, dict(url=etf.BAOSTOCK_URL, provider_code="0", bytes=len(frame), parameters=params,
                      sha256=sha256(frame).hexdigest()))
    put(tmp_path / "raw-sh-510050.sdk.json", dict(fields=fields.split(","), rows=record))
    _, rows = etf.baostock_decode(receipt)
    assert rows[0]["close"] == "2.891" and etf.baostock_status(rows[0]) == "traded"


def test_sina_closing_quote_parser(tmp_path):
    values = ["name", "2.883", "2.887", "2.891", "2.894", "2.878", "0", "0", "450641220", "1301386227.000"]
    values += ["0"] * 20 + [DS, "15:00:00"]
    raw = tmp_path / "q.body"
    raw.write_bytes(f'var hq_str_sh510050="{",".join(values)}";\nvar hq_str_sz159915="";\n'.encode("gb18030"))
    flows, prior = etf.sina_closing_quotes(raw, {"sh510050", "sz159915"}, SESSION)
    assert flows["sh510050"] == tuple(map(Decimal, ("2.883", "2.894", "2.878", "2.891", "450641220", "1301386227.000")))
    assert prior == {"sh510050": Decimal("2.887")}


def test_sse_directory_lane_name_follows_printed_date():
    assert etf.sse_directory_lane(date(2026, 12, 8)) == "sse-dec08-contract-directory"


def test_publication_control_records_empty_independent_report(tmp_path):
    root = tmp_path / "root"
    folder = root / "screener-sse-risk" / DS / "sse-risk"
    folder.mkdir(parents=True)
    (folder / "response.dat").write_bytes(b'{"result": []}')
    put(folder / "result.json", dict(state="empty_no_replay", raw_path=str(folder / "response.dat"),
                                     raw_sha256=lake.digest(folder / "response.dat")))
    control = root / "sse-risk-publication-control"
    control.mkdir()
    (control / "response.dat").write_bytes("日期,合约编码,交易代码,合约简称,Delta,Theta,Gamma,Vega,Rho\n".encode())
    put(control / "result.json", dict(state="retained_body", raw_sha256=lake.digest(control / "response.dat")))
    lane = etf.derive_publication_control(tmp_path, root, SESSION, "release", "sse", out=tmp_path / "out")
    status = lane.outputs["status.json"]
    assert status["state"] == "no_posted_dated_rows_in_independent_report" and not status["positive_publication"]
    assert status["control_validation"] == "ValueError" and not lane.rows
