"""Regression coverage for the Yahoo warehouse's bounded overlap repair."""
from importlib import import_module

import pandas as pd


def test_refresh_merges_an_interior_bar_and_resumes_a_partial_pair(tmp_path, monkeypatch):
    job = import_module("data_providers.warehouse.35_refresh_tail")
    raw_dir, adjusted_dir = tmp_path / "raw", tmp_path / "adjusted"
    raw_dir.mkdir()
    adjusted_dir.mkdir()
    raw_path, adjusted_path = raw_dir / "SPY.csv", adjusted_dir / "SPY.csv"
    raw_before = b"20102026,98,102,95,100,40\n22102026,102,107,98,105,60\n"
    adjusted_before = b"20102026,49,51,47.5,50,40\n22102026,51,53.5,49,52.5,60\n"
    raw_path.write_bytes(raw_before)
    adjusted_path.write_bytes(adjusted_before)
    dates = pd.to_datetime(["2026-10-19", "2026-10-20", "2026-10-21", "2026-10-22", "2026-10-23"])
    prices = pd.DataFrame(
        {
            "Open": [90, 98, 101, 102, 106],
            "High": [95, 102, 105, 107, 110],
            "Low": [89, 95, 96, 98, 104],
            "Close": [92, 100, 104, 105, 108],
            "Adj Close": [46, 50, 52, 52.5, 54],
            "Volume": [20, 40, 50, 60, 70],
        },
        index=dates,
    )
    # Advance the adjusted file beyond the normal five-row overlap.
    later_dates = pd.bdate_range("2026-10-26", "2026-11-06")
    later = pd.DataFrame(
        [prices.iloc[-1].to_dict()] * len(later_dates), index=later_dates, columns=prices.columns
    )
    prices = pd.concat([prices, later])
    requests = []

    def download(tickers, **kwargs):
        requests.append(tickers)
        assert kwargs["period"] == "1mo"
        return prices

    original_merge = job.merge_missing_rows

    def fail_raw_once(path, rows):
        if path == str(raw_path):
            raise OSError("simulated interruption before raw replacement")
        return original_merge(path, rows)

    monkeypatch.setattr(job.C, "ROOT", str(tmp_path))
    monkeypatch.setattr(job.C, "RAW", str(raw_dir))
    monkeypatch.setattr(job.C, "ADJUSTED", str(adjusted_dir))
    monkeypatch.setattr(job.sys, "argv", ["35_refresh_tail.py"])
    monkeypatch.setattr(job, "create_session", object)
    monkeypatch.setattr(job.yf, "download", download)
    monkeypatch.setattr(job, "SLEEP", 0)
    monkeypatch.setattr(job, "merge_missing_rows", fail_raw_once)

    assert job.main() == 1
    assert raw_path.read_bytes() == raw_before
    assert adjusted_path.read_bytes().splitlines()[:4] == [
        adjusted_before.splitlines()[0],
        b"21102026,50.5000,52.5000,48.0000,52.0000,50",
        adjusted_before.splitlines()[1],
        b"23102026,53.0000,55.0000,52.0000,54.0000,70",
    ]
    adjusted_after = adjusted_path.read_bytes()

    monkeypatch.setattr(job, "merge_missing_rows", original_merge)
    assert job.main() == 0
    raw_after = raw_path.read_bytes()
    assert raw_after.splitlines()[:4] == [
        raw_before.splitlines()[0],
        b"21102026,101.0000,105.0000,96.0000,104.0000,50",
        raw_before.splitlines()[1],
        b"23102026,106.0000,110.0000,104.0000,108.0000,70",
    ]
    assert len(raw_after.splitlines()) == 4 + len(later_dates)
    assert job.main() == 0
    assert raw_path.read_bytes() == raw_after
    assert adjusted_path.read_bytes() == adjusted_after
    assert requests == [["SPY"], ["SPY"], ["SPY"]]
