import json
from datetime import date

import duckdb
import pytest

from data_providers.client import MarketData
from data_providers.data.schema.cn import FUTURES_SESSION_SETTLEMENTS_DDL
from data_providers.jobs.cn_daily import deliver
from data_providers.jobs.cn_daily.stage import Lane, compare
from data_providers.lake import STORES, current, publish
from data_providers.provenance import DDL as PROVENANCE_DDL


@pytest.fixture
def home(tmp_path):
    for name, filename in STORES.items():
        path = tmp_path / filename
        path.parent.mkdir(parents=True, exist_ok=True)
        with duckdb.connect(str(path)) as con:
            con.execute("CREATE TABLE sample(day DATE, value DOUBLE)")
            con.execute("INSERT INTO sample VALUES ('2026-01-02', 1)")
            if name == "reference":
                con.execute("CREATE TABLE calendar(venue VARCHAR, day DATE, is_open BOOLEAN, session VARCHAR,"
                            " PRIMARY KEY(venue, day))")
                con.execute("""INSERT INTO calendar VALUES ('CN','2026-12-09',true,'full'),
                    ('CN','2026-12-10',true,'full'),('CN','2026-12-11',true,'full'),
                    ('CN','2026-12-12',false,NULL),('CN','2026-12-14',true,'full')""")
            if name == "cn":
                con.execute(FUTURES_SESSION_SETTLEMENTS_DDL)
                con.execute(PROVENANCE_DDL["source_receipts"])
    (tmp_path / "var" / "maintenance").mkdir(parents=True)
    publish(tmp_path)
    return tmp_path


def stage_session(home, root, day, settle=4512.6, name="cffex"):
    folder = root / "cffex" / day / "cffex"
    folder.mkdir(parents=True, exist_ok=True)
    raw = folder / "response.dat"
    raw.write_bytes(f"report {day} {settle}".encode())
    note = folder / "result.json"
    note.write_text(json.dumps({"day": day, "state": "downloaded_validated"}))
    lane = Lane(root, name, current(home).id)
    rid = lane.receipt("cn", datasource_tag="cffex_official_daily", provider="CFFEX", receipt_path=note,
                       raw_path=raw, endpoint="http://example.invalid/report.csv",
                       parameters={"session_date": day}, received_at=None)["receipt_id"]
    lane.add("cn", "futures_session_settlements",
             ("CFFEX", "IF", "IF2612", date.fromisoformat(day), "cffex_official_daily", settle, "今结算", rid, None))
    lane.write(home)
    return lane


def test_deliver_publishes_exact_stage_and_is_idempotent(home):
    root = home / "var" / "maintenance" / "market-catchup-cn-20261210"
    stage_session(home, root, "2026-12-10")
    parent = current(home).id
    cert = deliver.deliver(home, root, "2026-12-10", ["cffex"], progress=None)
    assert cert["parent"] == parent and cert["release"] == current(home).id
    assert cert["exact_differences"] == [0, 0] and cert["whole_release"]["ok"]
    assert cert["tables"]["cn.futures_session_settlements"]["selected_rows"] == 1
    rows = MarketData(home, release=cert["release"]).read("cn_futures_session_settlements")
    assert [(r["contract"], float(r["settlement"])) for r in rows] == [("IF2612", 4512.6)]
    # A second call with unchanged stages returns the existing certificate.
    assert deliver.deliver(home, root, "2026-12-10", ["cffex"], progress=None) == cert


def test_unadmitted_dates_are_rejected_unless_explicitly_admitted(home):
    root = home / "var" / "maintenance" / "market-catchup-cn-20261214"
    stage_session(home, root, "2026-12-09")
    parent = current(home).id
    with pytest.raises(ValueError, match="unadmitted dates"):
        deliver.collect(home, root, ["cffex"], parent, "2026-12-14")
    groups, proofs = deliver.collect(home, root, ["cffex"], parent, "2026-12-14",
                                     admissions={"cffex": ["2026-12-09"]})
    assert proofs["cffex"]["rows"]["cn.futures_session_settlements"] == 1


def test_neighbouring_sessions_skip_closed_days(home):
    from data_providers.lake import Release
    assert deliver.neighbours(Release(home), date(2026, 12, 11)) == (date(2026, 12, 10), date(2026, 12, 14))


def test_changed_retained_file_fails_custody(home):
    root = home / "var" / "maintenance" / "market-catchup-cn-20261210"
    stage_session(home, root, "2026-12-10")
    (root / "cffex" / "2026-12-10" / "cffex" / "response.dat").write_bytes(b"tampered")
    groups, _ = deliver.collect(home, root, ["cffex"], current(home).id, "2026-12-10")
    with pytest.raises(ValueError, match="Retained file changed"):
        deliver.precheck(home, groups, current(home).id)


def test_compare_detects_value_difference(home, tmp_path):
    a = stage_session(home, tmp_path / "a", "2026-12-10", settle=1.0)
    b = stage_session(home, tmp_path / "b", "2026-12-10", settle=2.0)
    ref = a.folder / "normalized" / "stage.json"
    assert compare(ref, ref) == {}
    diff = compare(b.folder / "normalized" / "stage.json", ref)
    assert diff["cn.futures_session_settlements"] == (1, 1)


def test_reobserved_snapshots_are_covered_and_conflicts_fail():
    class Snapshot:
        def table(self, store, table):
            return dict(primary_key=["venue", "contract", "report_date", "source"],
                        schema=[dict(name=n) for n in ("venue", "contract", "report_date", "source", "strike",
                                                       "source_receipt", "raw_sha256", "received_at")])

    db = duckdb.connect()
    cols = "venue VARCHAR, contract VARCHAR, report_date DATE, source VARCHAR, strike DOUBLE, " \
           "source_receipt VARCHAR, raw_sha256 VARCHAR, received_at TIMESTAMP"
    db.execute(f"CREATE TABLE live ({cols})")
    db.execute("INSERT INTO live VALUES ('GFEX','lc-C-1','2026-12-12','t',1,'r10','h10','2026-12-11 19:10:00')")
    db.execute(f"CREATE TEMP TABLE staged ({cols})")
    db.execute("INSERT INTO staged VALUES ('GFEX','lc-C-1','2026-12-12','t',1,'r11','h11','2026-12-11 19:11:00'),"
               "('GFEX','lc-C-2','2026-12-12','t',2,'r11','h11','2026-12-11 19:11:00')")
    key = ("cn", "option_contract_snapshots")
    assert deliver.drop_covered(db, Snapshot(), *key, "live") == 1
    assert db.execute("SELECT contract FROM staged").fetchall() == [("lc-C-2",)]
    # A row already merged by this delivery (same provenance) stays for the exact comparison.
    db.execute("INSERT INTO live SELECT * FROM staged")
    assert deliver.drop_covered(db, Snapshot(), *key, "live") == 0
    db.execute("UPDATE staged SET strike=3")
    with pytest.raises(ValueError, match="contradict"):
        deliver.drop_covered(db, Snapshot(), *key, "live")
    assert deliver.drop_covered(db, Snapshot(), "cn", "option_bars", "live") == 0
