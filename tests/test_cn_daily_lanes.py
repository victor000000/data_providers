from datetime import date

import pytest

from data_providers.jobs.cn_daily import __main__ as cli
from data_providers.jobs.cn_daily import lanes


def test_registry_names_are_unique_and_ordered_by_dependency():
    names = [s.name for s in lanes.REGISTRY]
    assert len(names) == len(set(names))
    # Exchange stages come before the IV and GFEX lanes that read them.
    assert names.index("gfex") < names.index("screener-iv-gfex") < names.index("screener-gfex-sina-history")
    assert names.index("screener-gfex-sina-history") < names.index("screener-gfex-sina-posted")
    assert names.index("screener-gfex-sina-posted") < names.index("gfex-si-selected-traded-pair")


def test_lane_selection_by_family_and_name():
    chosen = cli.selected(["exchange-iv", "cffex"])
    assert {s.name for s in chosen} == {"cffex", *(f"screener-iv-{v}" for v in ("cffex", "czce", "shfe", "gfex"))}
    with pytest.raises(SystemExit):
        cli.selected(["no-such-lane"])


def test_known_deviations_only_relax_hash_path_or_added_term_columns():
    provenance = {"receipt_id", "raw_sha256", "original_receipt_sha256", "raw_path", "original_receipt_path"}
    for (session, lane), item in cli.KNOWN_DEVIATIONS.items():
        date.fromisoformat(session)
        assert lane in lanes.by_name()
        assert item["reason"]
        # Either unreproducible provenance bytes, or the expiry/tenor added to CZCE and SHFE IV
        # after the reference session; the IV and every other value must still match.
        assert item["ignore"] <= provenance or (
            item["ignore"] == {"expiry", "tenor_days"} and lane in {"screener-iv-czce", "screener-iv-shfe"})


def test_previous_session_root_requires_one_retained_folder(tmp_path, monkeypatch):
    class DB:
        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False

        def execute(self, *a):
            return self

        def fetchone(self):
            return (date(2026, 12, 8),)

    monkeypatch.setattr(lanes.lake, "connect_store", lambda *a, **k: DB())
    base = tmp_path / "var" / "maintenance"
    (base / "market-catchup-cn-20261208-us-20261207" / "gfex").mkdir(parents=True)
    assert lanes.previous_session_root(tmp_path, date(2026, 12, 9), "r").name.endswith("-us-20261207")
    (base / "market-catchup-cn-20261208" / "gfex").mkdir(parents=True)
    with pytest.raises(FileNotFoundError):
        lanes.previous_session_root(tmp_path, date(2026, 12, 9), "r")


def test_gfex_dictionary_fetch_day_is_admitted_from_retained_results(tmp_path):
    import json
    terms = tmp_path / "gfex-terms"
    terms.mkdir()
    (terms / "result.json").write_text(json.dumps(dict(state="uncertain_preserved",
                                                       received_at="2026-12-11T19:11:45+00:00")))
    product = tmp_path / "gfex-product-terms" / "lc"
    product.mkdir(parents=True)
    (product / "result.json").write_text(json.dumps(dict(state="downloaded_validated", report_day="2026-12-12")))
    assert cli.dictionary_admissions(tmp_path, ["gfex", "cffex"]) == {"gfex": ["2026-12-12"]}
    assert cli.dictionary_admissions(tmp_path, ["cffex"]) == {}
