import csv
import json
from datetime import date, timedelta
from decimal import Decimal
from hashlib import sha256
from math import erf, exp, log, sqrt
from xml.etree import ElementTree as ET

import pandas as pd
import pytest

from data_providers.jobs.cn_daily import iv_exchange as iv
from data_providers.jobs.cn_daily.exchanges import lane_folder

SESSION = date(2026, 12, 10)


def black76(forward, strike, years, vol, call):
    n = lambda x: (1 + erf(x / sqrt(2))) / 2  # noqa: E731
    d1 = (log(forward / strike) + vol * vol * years / 2) / (vol * sqrt(years))
    d2 = d1 - vol * sqrt(years)
    disc = exp(-.02 * years)
    if call:
        return disc * (forward * n(d1) - strike * n(d2))
    return disc * (strike * n(-d2) - forward * n(-d1))


def retain(root, lane, body):
    folder = lane_folder(root, lane, SESSION)
    folder.mkdir(parents=True)
    raw = folder / "response.dat"
    raw.write_bytes(body)
    (folder / "result.json").write_text(json.dumps(dict(
        state="downloaded_validated", http_status=200, raw_path=str(raw), raw_bytes=len(body),
        raw_sha256=sha256(body).hexdigest(), endpoint=f"https://example.invalid/{lane}",
        received_at="2026-12-10T08:00:00+00:00")))


def roster(tmp_path, rows):
    path = tmp_path / "families.csv"
    with path.open("w", newline="") as out:
        w = csv.writer(out)
        w.writerow(["instrument", "venue", "family", "asset_class", "source", "typed_methods_seen"])
        for venue, family, tag, method in rows:
            w.writerow([f"CN:{venue}:{family}", venue, family, "futures_option", tag, method])
    return path


def test_seed_roster_is_the_recorded_december_roster():
    families, meta = iv.roster_families()
    assert meta["sha256"] == iv.ROSTER_SHA256
    assert families["CZCE", "ZC"]["source"] == "akshare_zc_hist"
    assert families["CFFEX", "IO"]["typed_methods_seen"] == iv.CFFEX_METHOD
    assert sum(v == "GFEX" and r["source"] == iv.GFEX_TAG for (v, _), r in families.items()) == 3


def test_cffex_lane_picks_the_pair_nearest_thirty_days(tmp_path):
    root = tmp_path / "session"
    near, far, short = date(2027, 1, 15), date(2027, 2, 19), date(2026, 12, 14)
    lines, nodes = ["合约代码,今结算,成交量"], []
    for product, forward in (("HO", 2800.0), ("IO", 4000.0), ("MO", 6000.0)):
        for expiry in (near, far, short):
            years = (expiry - SESSION).days / 365
            for strike in (forward - 100, forward, forward + 100):
                for side in "CP":
                    code = f"{product}{expiry:%y%m}-{side}-{int(strike)}"
                    price = black76(forward, strike, years, .2, side == "C")
                    lines.append(f"{code},{price:.4f},10")
                    nodes.append(f"<INDEX><TRADING_DAY>20261210</TRADING_DAY><PRODUCT_ID>{product}</PRODUCT_ID>"
                                 f"<INSTRUMENT_ID>{code}</INSTRUMENT_ID><OPEN_DATE>20261001</OPEN_DATE>"
                                 f"<END_TRADING_DAY>{expiry:%Y%m%d}</END_TRADING_DAY></INDEX>")
    retain(root, "cffex", "\n".join(lines).encode("gb18030"))
    retain(root, "cffex-terms", ("<tradeproperty>" + "".join(nodes) + "</tradeproperty>").encode())
    families = roster(tmp_path, [("CFFEX", p, iv.CFFEX_TAG, iv.CFFEX_METHOD) for p in ("HO", "IO", "MO")])

    lane = iv.cffex(tmp_path, root, SESSION, "parent", families, out=tmp_path / "out")

    assert lane.folder == tmp_path / "out" / "screener-iv-cffex"
    history = lane.rows["cn", "iv_history"]
    assert sorted(r[1] for r in history) == ["HO", "IO", "MO"]
    assert all(r[2] == near and r[3] == pytest.approx(.2, abs=1e-4) and r[5] == iv.CFFEX_TAG for r in history)
    [receipt] = lane.rows["history", "source_receipts"]
    observations = lane.rows["history", "iv_observations_v2"]
    assert {r[7] for r in observations} == {iv.CFFEX_METHOD} and {r[15] for r in observations} == {receipt[0]}
    assert {r[10] for r in observations} == {36} and {r[18] for r in observations} == {iv.DERIVED}
    chosen = lane.status["selections"]["2026-12-10"]["selections"]
    assert [c["strike"] for c in chosen] == [2800.0, 4000.0, 6000.0]


def test_cffex_rejects_a_roster_with_another_method(tmp_path):
    root = tmp_path / "session"
    families = roster(tmp_path, [("CFFEX", p, iv.CFFEX_TAG, "other") for p in ("HO", "IO", "MO")])
    b = iv._Builder(tmp_path, root, SESSION, "parent", families, "cffex", None)
    with pytest.raises(AssertionError):
        b.emit("CFFEX", "HO", iv.CFFEX_TAG, iv.CFFEX_METHOD, .2, dict(receipt_id="r", raw_sha256="s"))


def czce_row(code, settle, volume, vol_pct):
    return {"合约代码": code, "今结算": settle, "成交量(手)": volume, "隐含波动率": vol_pct, "交易日期": "2026-12-10"}


def test_czce_selects_the_most_traded_month_and_parity_strike():
    rows = [czce_row("AA701C100", "12.0", "50", "30.00"), czce_row("AA701P100", "2.0", "40", "32.00"),
            czce_row("AA701C110", "6.0", "50", "28.00"), czce_row("AA701P110", "5.5", "40", "29.00"),
            czce_row("AA703C110", "9.0", "10", "40.00"), czce_row("AA703P110", "8.9", "10", "40.00"),
            czce_row("BB701C10", "--", "0", "--"), czce_row("BB701P10", "--", "0", "--")]
    node =("<C><PrdCd>AA</PrdCd><ExchCd>XZCE</ExchCd><FrstTrdDt>2026-01-01</FrstTrdDt>"
            "<ExpiryDt>2026-12-11</ExpiryDt><UndlyCtrCd>AA701</UndlyCtrCd></C>")
    terms = {code: ET.fromstring(node) for code in ("AA701C110", "AA701P110")}
    note, venue_roster = iv.czce_select(pd.DataFrame(rows), terms, ["AA", "BB", "CC"], SESSION)
    # Recorded behaviour: roster products absent from the report still appear in the venue roster.
    assert venue_roster == ["AA", "BB", "CC"]
    assert note["AA"]["state"] == "qualified" and note["AA"]["month"] == "AA701" and note["AA"]["strike"] == 110
    assert note["AA"]["iv"] == pytest.approx(.285) and note["AA"]["native_iv_pct"] == ["28.00", "29.00"]
    assert note["AA"]["terms"]["AA701C110"] == ["2026-01-01", "2026-12-11", "AA701"]
    assert note["BB"]["state"] == note["CC"]["state"] == "dated_native_report_no_valid_iv"


def test_shfe_takes_the_top_volume_series_and_notes_ties():
    def entry(product, series, sigma, volume):
        return dict(PRODUCTID=f"{product}_o", INSTRUMENTID=series, SIGMA=sigma, VOLUME=Decimal(volume))
    document = {"o_cursigma": [entry("cu", "cu2701", "0.30", "900"), entry("cu", "cu2702", "0.25", "100"),
                               entry("sc", "sc2701", "0.50", "10"), entry("sc", "sc2702", "0.40", "10"),
                               entry("au", "au2702", "--", "10")]}
    notes = []
    picked = iv.shfe_select(document, {"CU": "SHFE", "SC": "INE"}, "2026-12-10", notes)
    assert picked == [dict(venue="SHFE", product="CU", native_series="cu2701", iv="0.30", volume="900")]
    assert notes == [dict(source=iv.SHFE_TAG, product="SC", day="2026-12-10", reason="equal_top_volume_distinct_sigma")]
    contracts = iv.shfe_contracts({"o_curinstrument": [
        dict(PRODUCTGROUPID="cu", INSTRUMENTID="cu2701C80000"), dict(PRODUCTGROUPID="cu", INSTRUMENTID="cu2701")]})
    assert contracts == {"CU": 1}


def test_shfe_notes_a_product_the_release_map_does_not_carry():
    document = {"o_cursigma": [dict(PRODUCTID="cm_o", INSTRUMENTID="cm2705", SIGMA="0.20", VOLUME=Decimal("5")),
                               dict(PRODUCTID="cu_o", INSTRUMENTID="cu2701", SIGMA="0.30", VOLUME=Decimal("9"))]}
    notes = []
    picked = iv.shfe_select(document, {"CU": "SHFE"}, "2026-12-21", notes)
    assert [r["product"] for r in picked] == ["CU"]
    assert notes == [dict(source=iv.SHFE_TAG, product="CM", day="2026-12-21", reason="product_not_in_release_map")]


def test_gfex_requires_terms_for_both_legs():
    expiry = date(2027, 1, 8)
    years = (expiry - SESSION).days / 365
    records, terms = [], {}
    for product, forward, covered in (("pd", 224.0, True), ("pt", 330.0, False)):
        for strike in (forward - 4, forward, forward + 4):
            for side in "CP":
                code = f"{product}2702-{side}-{strike:g}"
                records.append(dict(delivMonth=code, clearPrice=round(black76(forward, strike, years, .4, side == "C"), 6),
                                    volumn=5))
                if covered or side == "C":
                    terms[code] = (date(2026, 11, 1), expiry)
    calendar = [date(2026, 12, 31) + timedelta(days=i) for i in range(1, 40)]
    picked = iv.gfex_select(records, terms, calendar, SESSION)
    assert [p["product"] for p in picked] == ["PD"]
    assert picked[0]["strike"] == 224.0 and picked[0]["tenor"] == 29
    assert picked[0]["iv"] == pytest.approx(.4, abs=1e-6)


@pytest.mark.parametrize("stale_volume,picked_products", [(5, ["PS"]), (500, [])])
def test_gfex_withholds_a_ps_series_whose_terms_disagree_with_the_calendar(stale_volume, picked_products):
    calendar = [date(2026, 12, 31) + timedelta(days=i) for i in range(1, 60)]
    near, far = calendar[4], calendar[35]
    records, terms = [], {}
    for series, expiry, listed, volume in (("ps2702", near, near, 50), ("ps2703", far, far - timedelta(days=10), stale_volume)):
        years = (expiry - SESSION).days / 365
        for strike in (396.0, 400.0, 404.0):
            for side in "CP":
                code = f"{series}-{side}-{strike:g}"
                records.append(dict(delivMonth=code, clearPrice=round(black76(400.0, strike, years, .4, side == "C"), 6),
                                    volumn=volume))
                terms[code] = (date(2026, 11, 1), listed)
    picked = iv.gfex_select(records, terms, calendar, SESSION)
    assert [p["product"] for p in picked] == picked_products
    assert all(p["expiry"] == str(near) for p in picked)


def test_gfex_without_a_validated_options_lane_stages_nothing(tmp_path):
    lane = iv.gfex(tmp_path, tmp_path / "session", SESSION, "parent", None)
    assert not lane.rows
    assert lane.status["selections"]["2026-12-10"]["state"] == "source_not_complete"


def test_shfe_expiries_read_the_sessions_parameter_report(tmp_path):
    assert iv.shfe_expiries(tmp_path, SESSION) == {}
    folder = tmp_path / "shfe-masters" / str(SESSION)
    folder.mkdir(parents=True)
    rows = [dict(INSTRUMENTID="cu2701C98000", EXPIREDATE="2026-12-25"),
            dict(INSTRUMENTID="cu2701P96000 ", EXPIREDATE="2026-12-25"),
            dict(INSTRUMENTID="ru2702C15000", EXPIREDATE="2027-01-26"),
            dict(INSTRUMENTID="ru2702P15000", EXPIREDATE="2027-01-27")]
    body = json.dumps(dict(OptionContractBaseInfo=rows)).encode()
    raw = folder / "response.dat"
    raw.write_bytes(body)
    (folder / "result.json").write_text(json.dumps(dict(
        state="downloaded_validated", http_status=200, raw_path=str(raw), raw_bytes=len(body),
        raw_sha256=sha256(body).hexdigest())))
    # A series whose contracts disagree is left out rather than guessed.
    assert iv.shfe_expiries(tmp_path, SESSION) == {"cu2701": date(2026, 12, 25)}
