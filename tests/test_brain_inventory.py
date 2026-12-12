import json
from datetime import date, timedelta
from decimal import Decimal
from types import SimpleNamespace

import duckdb
import pytest

from data_providers.jobs.audit.brain_inventory import (
    ADV20, CN_RETURN_FIELD, CN_RETURN_METHOD, RETURNS,
    CN_ETF_OPTION_FIELDS, CN_ETF_OPTION_FLOW, CN_ETF_OPTION_METHOD, CN_ETF_OPTION_SOURCES,
    CN_ETF_OPTION_VOLUME_BROKER_SOURCE, CN_ETF_OPTION_VOLUME_MEAN, CN_ETF_OPTION_VOLUME_MIXED_SOURCE,
    cn_etf_option_volume_windows,
    CN_ETF_SHARE_VOLUME_METHOD, CN_ETF_SINA_VWAP_METHOD, CN_ETF_VWAP_METHOD, OPTION_UNDERLYING_VOLUME, VOLUME, VWAP,
    CN_ETF_SHARE_ACTIONS, STOCK_SPLIT, cn_etf_share_action_sample,
    CASH_DIVIDEND, CN_ETF_CASH_DISTRIBUTIONS, CN_ETF_CASH_DISTRIBUTION_SOURCE, cn_etf_cash_distribution_sample,
    cn_etf_cash_aggregate_sample, cn_etf_cash_sample,
    OPTION_OI_FIELDS, OPTION_OI_LISTING_SOURCE, OPTION_OI_METHOD, OPTION_OI_RATIO, OPTION_OI_SOURCE,
    average_volume_sample, build, classification, cn_etf_option_sample, corporate_action_sample, extend_fields, option_values,
    us_open_interest_sample,
)
from data_providers.lake import STORES, digest, publish


def field(key, description="Daily close price", types=("MATRIX",)):
    category, dataset, name = key.split(":")
    return {"field_key": key, "category_id": category, "dataset_id": dataset, "field_id": name,
                "descriptions_json": json.dumps([description]), "types_json": json.dumps(types)}


def test_definition_identity_and_vector_alignment_are_not_guessed():
    assert classification(field("pv:pv1:close"))["dataset"] == "us_prices"
    assert classification(field("pv:other:close"))["dataset"] is None
    assert classification(field("pv:pv1:close", types=("VECTOR",)))["status"] == "ambiguous_definition"
    assert classification(field("option:option1:opt1_price_close_ini", types=("VECTOR",)))["dataset"] is None
    assert classification(field("option:option6:opt6_30div"))["status"] == "ambiguous_definition"
    assert classification(field("pv:pv1:vwap"))["dataset"] is None
    assert classification(field("pv:pv1:returns"))["dataset"] is None


def test_mainland_etf_option_totals_use_exact_venue_and_receipt():
    day = date(2026, 11, 13)
    ticker = "CN:SZSE:ETF:159915"
    source = CN_ETF_OPTION_SOURCES["SZSE"]
    row = dict(underlying=ticker, day=day, source=source, method=CN_ETF_OPTION_METHOD,
               call_oi=20, put_oi=10, call_vol=40, put_vol=20, pcr_oi=0.5, pcr_vol=0.5,
               note=json.dumps(dict(receipt_id="exchange-report", native_trading_day=str(day))),
               source_receipt_id="exchange-report", provenance_status="explicit_receipt_membership_linked")

    def read_tagged(dataset, **filters):
        assert dataset == CN_ETF_OPTION_FLOW
        assert filters == dict(symbols=[ticker], start=day, end=day, source=source)
        return [row]

    client = SimpleNamespace(read_tagged=read_tagged, release=SimpleNamespace(id="pinned"))
    keys = set(CN_ETF_OPTION_FIELDS)
    for key, (column, _, description) in CN_ETF_OPTION_FIELDS.items():
        mapped = classification(field(key, description), market="CN", cn_etf_options=True)
        assert mapped["dataset"] == CN_ETF_OPTION_FLOW and mapped["column"] == column
    _, values, lineage, windows = cn_etf_option_sample(client, [ticker], day, day, keys)
    assert {value[0]: value[3] for value in values} == {
        key: row[entry[0]] for key, entry in CN_ETF_OPTION_FIELDS.items()
    }
    assert len(lineage) == 6 and all(entry[3] == "exchange-report" for entry in lineage)
    assert windows == []
    row["source_receipt_id"] = "different-report"
    with pytest.raises(ValueError, match="dated exchange report provenance"):
        cn_etf_option_sample(client, [ticker], day, day, keys)


def test_mainland_etf_share_volume_uses_only_raw_futu_share_rows():
    ticker, day = "CN:SSE:ETF:510050", date(2026, 11, 13)
    native = dict(instrument_id=ticker, day=day, source="futu", adjustment="raw", volume_unit="shares",
                  volume_native=351, source_receipt_id="native-shares", provenance_status="recorded_source_unlinked")

    def read_tagged(dataset, **filters):
        assert dataset == "cn_equity_daily"
        assert filters == dict(symbols=[ticker], start=day, end=day, source="futu")
        return [native, dict(native, adjustment="qfq"), dict(native, volume_unit="lots")]

    client = SimpleNamespace(read_tagged=read_tagged, release=SimpleNamespace(id="pinned"))
    keys = {VOLUME, OPTION_UNDERLYING_VOLUME}
    rows, values, lineage = cn_etf_cash_sample(client, [ticker], day, day, keys)
    assert rows == [native]
    assert {row[:6] for row in values} == {(key, ticker, day, 351, "shares", "futu") for key in keys}
    assert {row[:4] for row in lineage} == {(key, ticker, day, "native-shares") for key in keys}


def test_mainland_etf_can_select_raw_futu_prices_and_reuse_the_volume_row():
    ticker, day = "CN:SSE:ETF:510050", date(2026, 11, 16)
    native = dict(instrument_id=ticker, day=day, source="futu", adjustment="raw", volume_unit="shares",
                  volume_native=351, open=2.8, high=3.0, low=2.7, close=2.9,
                  source_receipt_id="raw-futu", provenance_status="raw_checksum_verified")
    calls = []

    def read_tagged(dataset, **filters):
        calls.append((dataset, filters["source"]))
        return [native, dict(native, adjustment="qfq", close=1.8)]

    client = SimpleNamespace(read_tagged=read_tagged, release=SimpleNamespace(id="pinned"))
    keys = {"pv:pv1:close", VOLUME}
    rows, values, lineage = cn_etf_cash_sample(client, [ticker], day, day, keys, futu_prices=True)
    assert calls == [("cn_equity_daily", "futu")]
    assert rows == [native]
    assert {value[0]: value[3] for value in values} == {"pv:pv1:close": 2.9, VOLUME: 351}
    assert {link[3] for link in lineage} == {"raw-futu"}


def test_mainland_etf_aggregates_keep_futu_methods_and_receipts():
    ticker, day = "CN:SSE:ETF:510050", date(2026, 11, 13)
    native = dict(instrument_id=ticker, day=day, method_id=CN_ETF_SHARE_VOLUME_METHOD,
                  field_id="trailing_20_session_mean_volume", units="shares", value=300,
                  lineage=json.dumps({"source_receipt_id": "futu-report"}))
    release = SimpleNamespace(id="pinned", manifest={"stores": {"history": {"tables": {"daily_indicators": {}}}}})
    client = SimpleNamespace(read=lambda *args, **kwargs: [native], release=release)
    values, links = cn_etf_cash_aggregate_sample(client, [ticker], day, day, {ADV20, VWAP})
    assert [value[:6] for value in values] == [(ADV20, ticker, day, 300, "shares", "futu")]
    assert [value[10] for value in values] == [CN_ETF_SHARE_VOLUME_METHOD]
    assert [link[:4] for link in links] == [(ADV20, ticker, day, "futu-report")]
    native.update(method_id=CN_ETF_VWAP_METHOD, field_id="daily_vwap", units="lots")
    with pytest.raises(ValueError, match="Invalid futu ETF cash aggregate"):
        cn_etf_cash_aggregate_sample(client, [ticker], day, day, {ADV20, VWAP})


def test_mainland_etf_sina_vwap_fills_only_dates_without_a_futu_vwap():
    ticker, day, previous = "CN:SSE:ETF:510050", date(2015, 6, 1), date(2015, 5, 29)
    native = dict(instrument_id=ticker, day=day, field_id="daily_vwap", units="CNY_per_share",
                  value=3, lineage=json.dumps({"source_receipt_id": "futu-report"}), method_id=CN_ETF_VWAP_METHOD)
    sina = dict(native, value=4, method_id=CN_ETF_SINA_VWAP_METHOD,
                lineage=json.dumps({"source_receipt_id": "sina-report"}))
    inputs = {"futu": [native], "sina_etf_daily": [sina, dict(sina, day=previous)]}
    release = SimpleNamespace(id="pinned", manifest={"stores": {"history": {"tables": {"daily_indicators": {}}}}})
    client = SimpleNamespace(read=lambda dataset, **kwargs: inputs[kwargs["source"]], release=release)
    values, links = cn_etf_cash_aggregate_sample(client, [ticker], previous, day, {VWAP})
    assert {(row[2], row[3], row[5]) for row in values} == {(day, 3, "futu"), (previous, 4, "sina_etf_daily")}
    assert {(row[2], row[3]) for row in links} == {(day, "futu-report"), (previous, "sina-report")}


def test_mainland_etf_share_action_preserves_issuer_date():
    ticker, day = "CN:SZSE:ETF:159922", date(2024, 11, 29)
    row = dict(instrument_id=ticker, action_date=day, ex_date=date(2024, 12, 2), action_type="split",
               new_shares_per_old_share=2.5, receipt_id="issuer-result", available_at=None,
               provenance_status="raw_checksum_verified")
    release = SimpleNamespace(id="pinned", manifest={"stores": {"reference": {"tables": {CN_ETF_SHARE_ACTIONS: {}}}}})
    client = SimpleNamespace(read=lambda *args, **kwargs: [row, dict(row, action_type="initial_conversion")],
                             release=release)
    assert classification(field(STOCK_SPLIT, "Stock split ratio"), market="CN",
                          cn_etf_options=True)["dataset"] == CN_ETF_SHARE_ACTIONS
    values, lineage = cn_etf_share_action_sample(client, [ticker], day, day, {STOCK_SPLIT})
    assert [value[:5] for value in values] == [(STOCK_SPLIT, ticker, day, 2.5, "new_shares_per_old_share")]
    assert lineage == [(STOCK_SPLIT, ticker, day, "issuer-result", "raw_checksum_verified")]


def test_mainland_etf_cash_distribution_preserves_post_split_share_basis():
    ticker, day = "CN:SZSE:ETF:159922", date(2024, 12, 2)
    row = dict(instrument_id=ticker, ex_date=day, gross_cash_cny_per_10=Decimal("1.2920"),
               share_basis="post_conversion", receipt_id="issuer-notice", available_at=None,
               provenance_status="raw_checksum_verified")
    release = SimpleNamespace(id="pinned", manifest={"stores": {"reference": {"tables": {CN_ETF_CASH_DISTRIBUTIONS: {}}}}})

    def read(dataset, **filters):
        assert dataset == CN_ETF_CASH_DISTRIBUTIONS
        assert filters == dict(symbols=[ticker], start=day, end=day, source=CN_ETF_CASH_DISTRIBUTION_SOURCE)
        return [row]

    client = SimpleNamespace(read=read, release=release)
    assert classification(field(CASH_DIVIDEND, "Dividend"), market="CN",
                          cn_etf_options=True, cn_etf_only=True)["dataset"] == CN_ETF_CASH_DISTRIBUTIONS
    values, lineage = cn_etf_cash_distribution_sample(client, [ticker], day, day, {CASH_DIVIDEND})
    assert [value[:9] for value in values] == [
        (CASH_DIVIDEND, ticker, day, 0.1292, "CNY_per_share", CN_ETF_CASH_DISTRIBUTION_SOURCE,
         CN_ETF_CASH_DISTRIBUTIONS, "post_conversion", None),
    ]
    assert lineage == [(CASH_DIVIDEND, ticker, day, "issuer-notice", "raw_checksum_verified")]


def test_option_volume_mean_requires_every_exchange_session():
    ticker = "CN:SSE:ETF:510050"
    days = [date(2026, 10, 1) + timedelta(days=i) for i in range(24)]
    sessions = [day for day in days if day.weekday() != 6]
    assert len(sessions) == 21
    rows = [dict(underlying=ticker, day=day, call_vol=i, put_vol=i,
                 source=CN_ETF_OPTION_SOURCES["SSE"], source_receipt_id=f"date-{i}")
            for i, day in enumerate(sessions)]
    values, lineage = cn_etf_option_volume_windows([ticker], sessions, rows, sessions[-2], "pinned")
    assert [row[:5] for row in values] == [
        (CN_ETF_OPTION_VOLUME_MEAN, ticker, sessions[-2], 19.0, "contracts"),
        (CN_ETF_OPTION_VOLUME_MEAN, ticker, sessions[-1], 21.0, "contracts"),
    ]
    assert len(lineage) == 40
    assert lineage[0] == (ticker, sessions[-2], sessions[0], 0, "date-0")
    values, lineage = cn_etf_option_volume_windows([ticker], sessions, rows[1:], sessions[-2], "pinned")
    assert [row[2] for row in values] == [sessions[-1]]
    assert len(lineage) == 20


def test_option_volume_complement_prefers_exchange_counts_and_retains_broker_receipt():
    ticker = "CN:SZSE:ETF:159919"
    days = [date(2021, 8, 2) + timedelta(days=i) for i in range(20)]
    native = [dict(underlying=ticker, day=day, call_vol=10, put_vol=20,
                   source=CN_ETF_OPTION_SOURCES["SZSE"], source_receipt_id="exchange")
              for day in days[1:]]
    supplemental = [
        dict(native[0], day=day, call_vol=5, put_vol=5,
             source=CN_ETF_OPTION_VOLUME_BROKER_SOURCE, source_receipt_id="broker")
        for day in days[:2]
    ]
    values, inputs = cn_etf_option_volume_windows(
        [ticker], days, native, days[-1], "pinned", supplemental=supplemental)
    assert [(row[3], row[5]) for row in values] == [(29, CN_ETF_OPTION_VOLUME_MIXED_SOURCE)]
    assert inputs[:2] == [
        (ticker, days[-1], days[0], 10, "broker"),
        (ticker, days[-1], days[1], 30, "exchange"),
    ]


@pytest.mark.parametrize("listing_source,call_total", [
    (OPTION_OI_LISTING_SOURCE, 0), (OPTION_OI_LISTING_SOURCE, 20), ("different_roster", 20),
])
def test_open_interest_total_requires_both_receipt_families(listing_source, call_total):
    key = "option:option6:opt6_ioc"
    indicator, description = OPTION_OI_FIELDS[key]
    assert classification(field(key, description))["column"] == indicator
    assert classification(field(key, description), market="CN")["dataset"] is None
    ratio = field(OPTION_OI_RATIO, "Ratio of total put option open interest to call option open interest "
                  "aggregated across all option maturities for the stock")
    assert classification(ratio)["units"] == "ratio"
    day = date(2026, 10, 22)
    with duckdb.connect() as con:
        con.execute("CREATE TABLE daily_indicators(market VARCHAR,venue VARCHAR,instrument_id VARCHAR,"
                    "symbol VARCHAR,day DATE,source VARCHAR,method_id VARCHAR,"
                    "field_id VARCHAR,value DOUBLE,units VARCHAR,lineage JSON)")
        details = json.dumps({"listing_scope_as_of": str(day), "listed_contracts": 2,
                              "source_receipt_ids": ["oi"], "listing_receipt_ids": ["listing"]})
        con.executemany("INSERT INTO daily_indicators VALUES ('US','OPRA','EWZ','EWZ', ?, ?, ?, ?, ?, 'contracts', ?)",
                        [(day, OPTION_OI_SOURCE, OPTION_OI_METHOD, column, total, details) for column, total in (
                            (indicator, call_total), ("option_open_interest_put_total", 10))])
        con.execute("CREATE TABLE source_receipts(receipt_id VARCHAR,datasource_tag VARCHAR,"
                    "provenance_status VARCHAR,raw_sha256 VARCHAR,original_receipt_sha256 VARCHAR)")
        con.executemany("INSERT INTO source_receipts VALUES (?, ?, 'raw_checksum_verified', ?, ?)",
                        [(receipt, source, "a"*64, "b"*64) for receipt, source in
                         (("oi", OPTION_OI_SOURCE), ("listing", listing_source))])
        release = SimpleNamespace(id="test-release", query=lambda _, table: f"SELECT * FROM {table}",
                                  manifest={"stores": {"history": {"tables": {
                                      "daily_indicators": {}, "source_receipts": {}}}}})
        if listing_source != OPTION_OI_LISTING_SOURCE:
            with pytest.raises(ValueError, match="Missing verified receipt"):
                us_open_interest_sample(con, release, ["EWZ"], day, day, {key, OPTION_OI_RATIO})
        else:
            values, lineage = us_open_interest_sample(con, release, ["EWZ"], day, day, {key, OPTION_OI_RATIO})
            expected = [(key, "EWZ", day, call_total, "contracts")]
            if call_total:
                expected.append((OPTION_OI_RATIO, "EWZ", day, 0.5, "ratio"))
            assert [value[:5] for value in values] == expected
            assert values[0][8] is None
            assert {row[-2:] for row in lineage} == {("source_receipt_ids", "oi"), ("listing_receipt_ids", "listing")}


@pytest.mark.parametrize("field_count", [{"counts": {"fields": 6}}, {"field_keys": 6}])
def test_inventory_uses_pinned_raw_values_not_adjusted_or_live_store(tmp_path, field_count):
    home, catalog = tmp_path / "runtime", tmp_path / "catalog"
    catalog.mkdir()
    for store, filename in STORES.items():
        path = home / filename
        path.parent.mkdir(parents=True, exist_ok=True)
        with duckdb.connect(str(path)) as c:
            if store == "universe":
                c.execute("CREATE TABLE prices(symbol VARCHAR,date DATE,open DOUBLE,high DOUBLE,"
                          "low DOUBLE,close DOUBLE,volume BIGINT,adj_close DOUBLE)")
                c.execute("INSERT INTO prices VALUES ('SPY','2026-10-01',10,12,9,11,0,5.5)")
            elif store == "history":
                c.execute("""CREATE TABLE daily_indicators(instrument_id VARCHAR,symbol VARCHAR,day DATE,source VARCHAR,
                    method_id VARCHAR,field_id VARCHAR,value DOUBLE,units VARCHAR,lineage JSON)""")
                c.execute("""INSERT INTO daily_indicators VALUES
                    ('US:ALPACA:SPY','SPY','2026-10-01','alpaca_sip_raw_daily',
                     'alpaca_sip_native_daily_vwap_v1','daily_vwap',10.625,'USD_per_share',?),
                    ('US:ALPACA:SPY','SPY','2026-10-01','alpaca_sip_raw_daily',
                     'another_method','daily_vwap',99,'USD_per_share',?),
                    ('US:MASSIVE:SPY','SPY','2026-10-01','massive_grouped_raw',
                     'massive_grouped_unadjusted_daily_vwap_v1','daily_vwap',11.625,'USD_per_share',?)""",
                    [json.dumps({"source_receipt_id": rid})
                     for rid in ("sip-page","sip-page","massive-page")])
                c.execute("""INSERT INTO daily_indicators VALUES
                    ('US:EQUITY:SPY','SPY','2026-10-01','ssga_us_fund_shares_outstanding',
                      'ssga_published_fund_shares_outstanding_on_reported_date_v1',
                      'fund_shares_outstanding',1066.18,'shares_millions',?),
                    ('US:SEC:CIK:0000000001','SPY','2026-10-02','sec_companyfacts_issuer_common_shares',
                      'sec_dei_entity_common_shares_on_reported_date_v1',
                      'issuer_common_shares_outstanding',55,'shares',?),
                    ('US:EQUITY:APH','APH','2026-10-01','sec_primary_filing_listed_equity_share_class',
                      'sec_primary_filing_listed_class_shares_at_context_date_v1',
                      'listed_class_shares_outstanding',2469261188,'shares',?),
                    ('US:EQUITY:SPY','SPY','2026-10-03','ssga_us_fund_shares_outstanding',
                      'ssga_published_fund_shares_outstanding_on_reported_date_v1',
                      'fund_shares_outstanding',4444,'shares_millions',?)""",
                    [json.dumps({"source_receipt_id":rid}) for rid in ("fund-page","fund-page","class-page","missing-page")])
                c.execute("""CREATE TABLE source_receipts(receipt_id VARCHAR,datasource_tag VARCHAR,
                    provenance_status VARCHAR,raw_sha256 VARCHAR,original_receipt_sha256 VARCHAR)""")
                c.execute("""INSERT INTO source_receipts VALUES
                    ('sip-page','alpaca_sip_raw_daily','raw_checksum_verified',repeat('a',64),repeat('b',64)),
                    ('massive-page','massive_grouped_raw','raw_checksum_verified',repeat('a',64),repeat('d',64)),
                    ('cap-page','stockanalysis_equity_market_cap_headline_rounded_v1','raw_checksum_verified',
                     repeat('c',64),repeat('d',64)),
                    ('fund-page','ssga_us_fund_shares_outstanding','raw_checksum_verified',
                     repeat('e',64),repeat('f',64)),
                    ('class-page','sec_primary_filing_listed_equity_share_class','raw_checksum_verified',
                     repeat('a',64),repeat('f',64))""")
                c.execute("""CREATE TABLE capitalization_observations(symbol VARCHAR, source VARCHAR,
                    retrieved_at TIMESTAMPTZ, effective_date DATE, metric VARCHAR, value DOUBLE,
                    currency VARCHAR, receipt_sha256 VARCHAR)""")
                c.execute("""INSERT INTO capitalization_observations
                    SELECT 'SPY','stockanalysis_equity_market_cap_headline_rounded_v1',retrieved::TIMESTAMPTZ,
                        effective::DATE,metric,amount,currency,'cap-page'
                    FROM (VALUES ('2026-11-14','2026-10-01','equity_market_cap',15000000,'USD'),
                                 ('2026-11-14','2026-10-02','fund_total_assets',99000000,'USD'),
                                 ('2026-11-14','2026-10-03','equity_market_cap',99000000,'CAD'),
                                 ('2026-10-03',NULL,'equity_market_cap',99000000,'USD')
                         ) AS native(retrieved,effective,metric,amount,currency)""")
            else:
                c.execute("CREATE TABLE empty(value DOUBLE)")
    release = publish(home)["release"]
    with duckdb.connect(str(home / STORES["universe"])) as c:
        c.execute("UPDATE prices SET close=999")
    with duckdb.connect() as c:
        c.execute("CREATE TABLE fields(field_key VARCHAR,category_id VARCHAR,dataset_id VARCHAR,"
                  "field_id VARCHAR,descriptions_json JSON,types_json JSON)")
        for key in ["pv:pv1:close", "pv:pv1:volume", "pv:pv1:vwap", "pv:pv1:cap", "pv:pv1:sharesout", "option:option1:opt1_price_close_ini"]:
            description = {"pv:pv1:vwap": "Daily volume weighted average price",
                           "pv:pv1:cap": "Daily market capitalization (in millions)",
                           "pv:pv1:sharesout": "Daily outstanding shares (in millions)"}.get(key, "Daily close price")
            c.execute("INSERT INTO fields VALUES (?,?,?,?,?,?)", list(field(key, description).values()))
        c.execute("COPY fields TO ? (FORMAT PARQUET)", [str(catalog / "fields.parquet")])
    (catalog / "manifest.json").write_text(json.dumps({
        **field_count, "sha256": {"fields.parquet": digest(catalog / "fields.parquet")}}))
    folder, report = build(catalog, home=home, release=release, symbols=("SPY","APH"))
    assert report["sample_values"] == 6
    assert report["mapping_status_counts"] == {"observed": 5, "metadata_only": 1}
    assert report["capitalization_source_partitions"]
    assert not report["brain_value_equivalence_verified"]
    with duckdb.connect(str(folder / "inventory.duckdb"), read_only=True) as c:
        assert c.execute("SELECT value FROM sample_values WHERE field_key='pv:pv1:close'").fetchone() == (11,)
        assert c.execute("SELECT value FROM sample_values WHERE field_key='pv:pv1:volume'").fetchone() == (0,)
        assert c.execute("""SELECT v.value,v.units,l.source_receipt_id,l.provenance_status
             FROM sample_values v JOIN sample_lineage l USING(field_key,symbol,session_date)
             WHERE field_key='pv:pv1:vwap'""").fetchone() == (10.625, "USD_per_share", "sip-page", "raw_checksum_verified")
        assert c.execute("""SELECT v.session_date,v.value,v.units,l.source_receipt_id
             FROM sample_values v JOIN sample_lineage l USING(field_key,symbol,session_date)
             WHERE field_key='pv:pv1:cap'""").fetchall() == [(date(2026, 10, 1), 15.0, "USD_millions", "cap-page")]
        assert c.execute("""SELECT v.session_date,v.value,v.units,l.source_receipt_id
             FROM sample_values v JOIN sample_lineage l USING(field_key,symbol,session_date)
             WHERE field_key='pv:pv1:sharesout' ORDER BY v.symbol""").fetchall() == [
                 (date(2026,10,1),2469.261188,"shares_millions","class-page"),
                 (date(2026,10,1),1066.18,"shares_millions","fund-page")
             ]
        assert c.execute("SELECT count(*) FROM sample_values WHERE available_at IS NOT NULL").fetchone() == (0,)
    folder, report = build(catalog, home=home, release=release, symbols=("SPY",),
                           us_vwap_source="massive_grouped_raw")
    assert report["us_vwap_source"] == "massive_grouped_raw"
    with duckdb.connect(str(folder / "inventory.duckdb"), read_only=True) as c:
        assert c.execute("""SELECT v.value,v.source,l.source_receipt_id
            FROM sample_values v JOIN sample_lineage l USING(field_key,symbol,session_date)
            WHERE v.field_key='pv:pv1:vwap'""").fetchall() == [(11.625,"massive_grouped_raw","massive-page")]
    (catalog / "fields.parquet").write_bytes(b"tampered")
    with pytest.raises(ValueError, match="checksum"):
        build(catalog, home=home)


def test_no_missing_runtime_creation_and_bounded_window(tmp_path):
    with pytest.raises(ValueError, match="Sample"):
        build(tmp_path, home=tmp_path / "absent", start="2014-01-01")
    assert not (tmp_path / "absent").exists()


def test_mainland_sample_uses_raw_bars_and_unambiguous_cash_events(tmp_path):
    home, catalog = tmp_path / "runtime", tmp_path / "catalog"
    catalog.mkdir()
    for store, filename in STORES.items():
        path = home / filename
        path.parent.mkdir(parents=True, exist_ok=True)
        with duckdb.connect(str(path)) as con:
            if store == "cn":
                con.execute("""CREATE TABLE equity_daily(instrument_id VARCHAR,day DATE,source VARCHAR,
                    adjustment VARCHAR,open DOUBLE,high DOUBLE,low DOUBLE,close DOUBLE,
                    receipt_reference VARCHAR,volume_native DOUBLE,volume_unit VARCHAR,turnover_native DOUBLE)""")
                con.execute("""INSERT INTO equity_daily VALUES
                    ('CN:SZSE:EQUITY:000538','2026-10-12','sina_cn_stock_daily','raw',10,12,9,11,'raw-page',99,'shares',1089),
                    ('CN:SZSE:EQUITY:000538','2026-10-12','sina_cn_stock_daily','qfq',5,6,4.5,5.5,'factor',99,'vendor_native_unverified',1089),
                    ('CN:SZSE:EQUITY:000538','2026-10-12','baostock_cn_stock_daily','raw',10,12,9,11,'share-page',100,'shares',1015),
                    ('CN:SZSE:EQUITY:000538','2026-10-13','baostock_cn_stock_daily','raw',10,12,9,11,'share-page',102,'lots',1015),
                    ('CN:SZSE:EQUITY:000538','2026-10-12','sina_cn_stock_daily_kline_api','raw',15,17,14,16,'overlap-kline',100,'shares',NULL),
                    ('CN:SZSE:EQUITY:000538','2026-10-13','sina_cn_stock_daily_kline_api','raw',12,13,11,12.5,'kline',102,'shares',NULL),
                    ('CN:SZSE:EQUITY:000538','2026-10-14','sina_cn_stock_daily_kline_api','raw',12,13,11,12.5,'unverified-kline',102,'shares',NULL),
                    ('CN:SZSE:EQUITY:000538','2026-10-15','sina_cn_stock_daily_kline_api','raw',12,13,11,12.5,'kline',102,'shares',NULL),
                    ('CN:SZSE:EQUITY:000538','2026-10-15','sina_cn_stock_daily_kline_api','qfq',6,6.5,5.5,6.25,'adjusted-kline',102,'shares',NULL)""")
                con.execute("""INSERT INTO equity_daily
                    SELECT 'CN:SZSE:EQUITY:000538',day::DATE,'sina_cn_stock_daily','raw',10,12,9,11,
                        'raw-page',99,'shares',1089
                    FROM generate_series(DATE '2026-09-15',DATE '2026-10-11',INTERVAL 1 DAY) AS days(day)
                    WHERE isodow(day)<=5""")
                con.execute("ALTER TABLE equity_daily ADD COLUMN symbol VARCHAR DEFAULT '000538'")
                con.execute("""CREATE TABLE source_receipts(receipt_id VARCHAR,datasource_tag VARCHAR,
                    provenance_status VARCHAR,raw_sha256 VARCHAR,original_receipt_sha256 VARCHAR,
                    native_parameters JSON)""")
                con.execute("""INSERT INTO source_receipts VALUES
                    ('raw-page','sina_cn_stock_daily','raw_checksum_verified',repeat('a',64),repeat('b',64),NULL),
                    ('share-page','baostock_cn_stock_daily','raw_checksum_verified',repeat('c',64),repeat('d',64),NULL),
                    ('kline','sina_cn_stock_daily_kline_api','raw_checksum_verified',repeat('e',64),repeat('f',64),
                     '{"instrument_id":"CN:SZSE:EQUITY:000538","day":"2026-10-13","adjustment":"raw"}'),
                    ('overlap-kline','sina_cn_stock_daily_kline_api','raw_checksum_verified',repeat('a',64),repeat('f',64),
                     '{"instrument_id":"CN:SZSE:EQUITY:000538","day":"2026-10-12","adjustment":"raw"}'),
                    ('adjusted-kline','sina_cn_stock_daily_kline_api','raw_checksum_verified',repeat('a',64),repeat('e',64),
                     '{"instrument_id":"CN:SZSE:EQUITY:000538","day":"2026-10-15","adjustment":"qfq"}'),
                    ('unverified-kline','sina_cn_stock_daily_kline_api','recorded_source_unlinked',NULL,NULL,NULL)""")
            elif store == "reference":
                con.execute("""CREATE TABLE cn_equity_distribution_observations(
                    instrument_id VARCHAR,ex_date DATE,gross_cash_cny_per_10 DECIMAL(24,10),
                    source VARCHAR,receipt_id VARCHAR,provenance_status VARCHAR)""")
                con.execute("""INSERT INTO cn_equity_distribution_observations
                    SELECT 'CN:SZSE:EQUITY:000538',ex::DATE,gross,'eastmoney_choice_cn_equity_distribution',
                           'event-page','raw_checksum_verified'
                    FROM (VALUES ('2026-10-12',1.23),('2026-10-13',0),('2026-10-13',0.75),('2026-10-14',2),('2026-10-14',3))
                      AS events(ex,gross)""")
                con.execute("""INSERT INTO cn_equity_distribution_observations
                    SELECT 'CN:SZSE:EQUITY:000538',ex::DATE,gross,'cninfo_szse_issuer_cash_distribution',
                           'issuer-page','raw_checksum_verified'
                    FROM (VALUES ('2026-10-12',1.23),('2026-10-14',2),('2026-10-15',10.38)) AS events(ex,gross)""")
                con.execute("""CREATE TABLE source_receipts(receipt_id VARCHAR,datasource_tag VARCHAR,
                    provenance_status VARCHAR)""")
                con.execute("""INSERT INTO source_receipts VALUES
                    ('event-page','eastmoney_choice_cn_equity_distribution','raw_checksum_verified'),
                    ('issuer-page','cninfo_szse_issuer_cash_distribution','raw_checksum_verified'),
                    ('calendar-page','test_venue_calendar','raw_checksum_verified')""")
                con.execute("""CREATE TABLE calendar AS
                    SELECT 'SZSE'::VARCHAR AS venue,day::DATE AS day,isodow(day)<=5 AS is_open,'day' AS session
                    FROM generate_series(DATE '2026-09-15', DATE '2026-10-12', INTERVAL 1 DAY) AS days(day)""")
            elif store == "history":
                con.execute("""CREATE TABLE daily_indicators(instrument_id VARCHAR,day DATE,source VARCHAR,
                    method_id VARCHAR,field_id VARCHAR,value DOUBLE,units VARCHAR,lineage JSON)""")
                con.execute("""INSERT INTO daily_indicators VALUES
                    ('CN:SZSE:EQUITY:000538','2026-10-12','baostock_cn_stock_daily',
                     'trailing_20_cn_sessions_inclusive_v1','trailing_20_session_mean_volume',110,'shares',?)""",
                    [json.dumps({"input_receipt_ids": ["share-page"] * 20})])
                con.execute("""INSERT INTO daily_indicators VALUES
                    ('CN:SZSE:EQUITY:000538','2026-10-12','baostock_cn_stock_daily',
                     'baostock_daily_turnover_per_share_v1','daily_vwap',10.15,'CNY_per_share',?)""",
                    [json.dumps({"source_receipt_id": "share-page"})])
                con.executemany("""INSERT INTO daily_indicators VALUES
                    ('CN:SZSE:EQUITY:000538','2026-10-12','sina_cn_stock_daily',?,?,?,?,?)""", [
                    ("trailing_20_cn_sessions_sina_share_volume_v1","trailing_20_session_mean_volume",
                     99,"shares",json.dumps({"source_receipt_id":"raw-page","sessions":20,
                                            "window_start":"2026-09-15","window_end":"2026-10-12",
                                            "calendar_receipt_id":"calendar-page"})),
                    ("sina_daily_turnover_per_share_v1","daily_vwap",11,"CNY_per_share",
                     json.dumps({"source_receipt_id":"raw-page"})),
                ])
                con.executemany("""INSERT INTO daily_indicators VALUES
                    ('CN:SZSE:EQUITY:000538','2026-10-12','baostock_cn_stock_daily',?,?,?,?,?)""", [
                    (CN_RETURN_METHOD,CN_RETURN_FIELD,0.1,"fraction",
                     json.dumps({"source_receipt_id":"share-page","raw_close_cny":11,
                                 "native_reference_close_cny":10})),
                    ("baostock_exchange_reference_close_log_return_v1","daily_exchange_reference_close_log_return",
                     0.0953,"fraction",json.dumps({"source_receipt_id":"share-page"})),
                ])
            else:
                con.execute("CREATE TABLE empty(value DOUBLE)")
    release = publish(home)["release"]
    with duckdb.connect() as con:
        con.execute("""CREATE TABLE fields(field_key VARCHAR,category_id VARCHAR,dataset_id VARCHAR,
            field_id VARCHAR,descriptions_json JSON,types_json JSON)""")
        for key, description in (("close", "Daily close price"), ("volume", "Daily volume in shares"),
                                 ("adv20", "Average daily volume in past 20 days"),
                                 ("dividend", "Dividend"), ("split", "Stock split ratio"),
                                 ("vwap", "Daily volume weighted average price"), ("returns", "Daily returns")):
            con.execute("INSERT INTO fields VALUES (?,?,?,?,?,?)", list(field("pv:pv1:" + key, description).values()))
        con.execute("COPY fields TO ? (FORMAT PARQUET)", [str(catalog / "fields.parquet")])
    (catalog / "manifest.json").write_text(json.dumps({
        "field_keys": 7, "sha256": {"fields.parquet": digest(catalog / "fields.parquet")}}))
    folder, report = build(catalog, home=home, release=release, symbols=["CN:SZSE:EQUITY:000538"],
                           market="CN", start="2026-10-12", end="2026-10-15")
    assert report["sample_values"] == 7 and report["market"] == "CN"
    with duckdb.connect(str(folder / "inventory.duckdb"), read_only=True) as con:
        assert con.execute("""SELECT field_key,session_date,value,source_receipt_id FROM sample_values
            JOIN sample_lineage USING(field_key,symbol,session_date) ORDER BY field_key,session_date""").fetchall() == [
            (ADV20, date(2026, 10, 12), 110.0, "share-page"),
            ("pv:pv1:close", date(2026, 10, 12), 11.0, "raw-page"),
            ("pv:pv1:dividend", date(2026, 10, 12), 0.123, "issuer-page"),
            ("pv:pv1:dividend", date(2026, 10, 13), 0.075, "event-page"),
            ("pv:pv1:dividend", date(2026, 10, 15), 1.038, "issuer-page"),
            ("pv:pv1:volume", date(2026, 10, 12), 100.0, "share-page"),
            ("pv:pv1:vwap", date(2026, 10, 12), 10.15, "share-page"),
        ]
        assert con.execute("SELECT field_key FROM mapping WHERE status='metadata_only' ORDER BY 1").fetchall() == [
            (RETURNS,),
            ("pv:pv1:split",),
        ]
        assert con.execute("SELECT DISTINCT provenance_status FROM sample_lineage").fetchall() == [
            ("raw_checksum_verified",),
        ]
    sina_folder, sina_report = build(
        catalog, home=home, release=release, symbols=["CN:SZSE:EQUITY:000538"],
        market="CN", start="2026-10-12", end="2026-10-15", cn_share_source="sina_cn_stock_daily")
    assert sina_report["cn_share_source"] == "sina_cn_stock_daily" and sina_report["sample_values"] == 7
    assert report["cn_share_source"] == "baostock_cn_stock_daily"
    kline_folder, kline_report = build(
        catalog, home=home, release=release, symbols=["CN:SZSE:EQUITY:000538"],
        market="CN", start="2026-10-12", end="2026-10-15", cn_sina_kline_complement=True)
    assert kline_report["sample_values"] == 8 and kline_report["cn_sina_kline_complement_ohlc_values"] == 1
    assert kline_report["sample_sessions"] == 2
    with duckdb.connect(str(kline_folder / "inventory.duckdb"), read_only=True) as con:
        assert con.execute("""SELECT s.session_date,s.value,s.source,l.source_receipt_id,l.provenance_status
            FROM sample_values s JOIN sample_lineage l USING(field_key,symbol,session_date)
            WHERE s.field_key='pv:pv1:close' ORDER BY s.session_date""").fetchall() == [
                (date(2026, 10, 12), 11.0, "sina_cn_stock_daily", "raw-page", "raw_checksum_verified"),
                (date(2026, 10, 13), 12.5, "sina_cn_stock_daily_kline_api", "kline", "raw_checksum_verified"),
            ]
    with duckdb.connect(str(sina_folder / "inventory.duckdb"), read_only=True) as con:
        assert con.execute("""SELECT field_key,value,source,method_version,source_receipt_id
            FROM sample_values JOIN sample_lineage USING(field_key,symbol,session_date)
            WHERE field_key IN ('pv:pv1:adv20','pv:pv1:volume','pv:pv1:vwap') ORDER BY field_key
            """).fetchall() == [
                (ADV20,99.0,"sina_cn_stock_daily","trailing_20_cn_sessions_sina_share_volume_v1","raw-page"),
                ("pv:pv1:volume",99.0,"sina_cn_stock_daily","source_native_daily_v1","raw-page"),
                ("pv:pv1:vwap",11.0,"sina_cn_stock_daily","sina_daily_turnover_per_share_v1","raw-page"),
            ]
        assert con.execute("SELECT method_version FROM mapping WHERE field_key=?", [ADV20]).fetchone() == (
            "trailing_20_cn_sessions_sina_share_volume_v1",)
    chosen = dict(market="CN", start="2026-10-12", end="2026-10-15",
                  symbols=["CN:SZSE:EQUITY:000538"], cn_return_method=CN_RETURN_METHOD)
    returns_folder, returns_report = build(catalog, home=home, release=release, **chosen)
    assert returns_report["cn_return_method"] == CN_RETURN_METHOD
    with duckdb.connect(str(returns_folder/"inventory.duckdb"),read_only=True) as con:
        assert con.execute("""SELECT value,units,method_version,source_receipt_id,provenance_status
            FROM sample_values JOIN sample_lineage USING(field_key,symbol,session_date)
            WHERE field_key=?""",[RETURNS]).fetchall() == [
                (0.1,"fraction",CN_RETURN_METHOD,"share-page","raw_checksum_verified")
            ]
    # A refreshed daily response can extend a window with a distinct receipt.
    with duckdb.connect(str(home / STORES["cn"])) as con:
        con.execute("""INSERT INTO source_receipts VALUES
            ('earlier-page','sina_cn_stock_daily','raw_checksum_verified',repeat('a',64),repeat('b',64),NULL)""")
        con.execute("""UPDATE equity_daily SET receipt_reference='earlier-page'
            WHERE source='sina_cn_stock_daily' AND day<'2026-10-12'""")
    sina_window = dict(market="CN", start="2026-10-12", end="2026-10-15",
                       symbols=["CN:SZSE:EQUITY:000538"], cn_share_source="sina_cn_stock_daily")
    receipt_lineage = ["earlier-page"] * 19 + ["raw-page"]
    update_window = """UPDATE daily_indicators SET lineage=json_merge_patch(lineage, ?)
        WHERE method_id='trailing_20_cn_sessions_sina_share_volume_v1'"""
    with duckdb.connect(str(home / STORES["history"])) as con:
        con.execute(update_window, [json.dumps({"input_receipt_ids": receipt_lineage})])
    refreshed = publish(home)["release"]
    assert build(catalog, home=home, release=refreshed, **sina_window)[1]["sample_values"] == 7
    with duckdb.connect(str(home / STORES["history"])) as con:
        con.execute(update_window, [json.dumps({"input_receipt_ids": receipt_lineage[::-1]})])
    wrong_order = publish(home)["release"]
    with pytest.raises(ValueError, match="20 verified source sessions"):
        build(catalog, home=home, release=wrong_order, **sina_window)
    with duckdb.connect(str(home / STORES["history"])) as con:
        con.execute(update_window, [json.dumps({"input_receipt_ids": receipt_lineage})])
        con.execute("UPDATE daily_indicators SET value=0.2 WHERE method_id=?", [CN_RETURN_METHOD])
    wrong_return = publish(home)["release"]
    with pytest.raises(ValueError, match="exchange-reference return"):
        build(catalog, home=home, release=wrong_return, **chosen)
    with duckdb.connect(str(home / STORES["reference"])) as con:
        con.execute("UPDATE calendar SET is_open=FALSE WHERE day='2026-10-08'")
    incomplete = publish(home)["release"]
    with pytest.raises(ValueError, match="20 verified source sessions"):
        build(catalog, home=home, release=incomplete, symbols=["CN:SZSE:EQUITY:000538"],
              market="CN", start="2026-10-12", end="2026-10-15", cn_share_source="sina_cn_stock_daily")
    with pytest.raises(ValueError, match="venue-qualified"):
        build(catalog, home=home, release=release, symbols=["000538"], market="CN")


def test_option_underlying_volume_uses_exact_catalog_definition():
    key = "option:option6:opt6_stkvolu"
    description = "Total stock trading volume for the underlying asset, measured in shares"
    result = classification(field(key, description))
    assert (result["dataset"], result["column"], result["units"]) == ("us_prices", "volume", "shares")
    assert classification(field(key, "Total option contract volume"))["status"] == "ambiguous_definition"
    assert classification(field(key, description, types=("VECTOR",)))["status"] == "ambiguous_definition"


def test_average_volume_requires_twenty_exchange_sessions(monkeypatch):
    from contextlib import contextmanager
    from datetime import timedelta
    from types import SimpleNamespace

    start = date(2026, 10, 19)
    days = [start + timedelta(days=i) for i in range(-35, 2)
            if (start + timedelta(days=i)).weekday() < 5][-21:]

    class Reference:
        def execute(self, query, parameters):
            selected = [day for day in days if (day < start) == (len(parameters) == 1)]
            self.rows = [(day,) for day in (list(reversed(selected))[:19] if len(parameters) == 1 else selected)]
            return self

        def fetchall(self):
            return self.rows

    @contextmanager
    def reference(*args, **kwargs):
        yield Reference()

    monkeypatch.setattr("data_providers.jobs.audit.brain_inventory.connect_store", reference)
    prices = [{"symbol": symbol, "date": day, "volume": i}
              for i, day in enumerate(days) for symbol in ("SPY", "QQQ")
              if symbol == "SPY" or i != 10]
    client = SimpleNamespace(home=None, release=SimpleNamespace(id="pinned"),
                             read=lambda *args, **kwargs: prices)
    assert classification(field(ADV20, "Average daily volume in past 20 days"))["column"] == "volume"
    assert classification(field(ADV20, "Daily volume"))["status"] == "ambiguous_definition"
    rows = average_volume_sample(client, ("SPY", "QQQ"), start, days[-1])
    assert [row[:4] for row in rows] == [(ADV20, "SPY", start, 9.5), (ADV20, "SPY", days[-1], 10.5)]


def test_corporate_actions_leave_missing_and_ambiguous_days_unpopulated(monkeypatch):
    from contextlib import contextmanager
    from types import SimpleNamespace

    @contextmanager
    def reference(*args, **kwargs):
        with duckdb.connect() as con:
            con.execute("CREATE TABLE dividends(symbol VARCHAR,date DATE,amount DOUBLE)")
            con.execute("INSERT INTO dividends VALUES ('SPY','2026-10-01',1.2),"
                        "('SPY','2026-10-02',1),('SPY','2026-10-02',2)")
            con.execute("CREATE TABLE splits(symbol VARCHAR,date DATE,ratio DOUBLE)")
            con.execute("INSERT INTO splits VALUES ('SPY','2026-10-02',0.1)")
            yield con

    monkeypatch.setattr("data_providers.jobs.audit.brain_inventory.connect_store", reference)
    client = SimpleNamespace(home=None, release=SimpleNamespace(id="pinned"))
    keys = {"pv:pv1:dividend", "pv:pv1:split"}
    rows = corporate_action_sample(client, ("SPY",), date(2026, 10, 1), date(2026, 10, 3), keys)
    assert [row[:5] for row in rows] == [
        ("pv:pv1:dividend", "SPY", date(2026, 10, 1), 1.2, "source_quote_currency_per_share"),
        ("pv:pv1:split", "SPY", date(2026, 10, 2), 0.1, "new_shares_per_old_share"),
    ]
    assert all(row[8] is None for row in rows)


def test_fresh_union_keeps_unconfirmed_keys_and_both_description_sets(tmp_path):
    with duckdb.connect() as con:
        con.execute("CREATE TABLE fields(field_key VARCHAR,category_id VARCHAR,dataset_id VARCHAR,"
                    "field_id VARCHAR,descriptions_json JSON,types_json JSON)")
        for key in ("pv:pv1:close", "pv:other:cached_only"):
            con.execute("INSERT INTO fields VALUES (?,?,?,?,?,?)", list(field(key).values()))
        con.execute("CREATE TABLE supplement AS SELECT * FROM fields WHERE false")
        for key in ("pv:pv1:close", "pv:new:fresh_only"):
            con.execute("INSERT INTO supplement VALUES (?,?,?,?,?,?)",
                        list(field(key, description="Fresh scoped description").values()))
        con.execute("COPY supplement TO ? (FORMAT PARQUET)", [str(tmp_path / "fields.parquet")])
        con.execute("COPY (SELECT 'HKG' region, 'receipt.json' source_receipt) TO ? (FORMAT PARQUET)",
                    [str(tmp_path / "availability.parquet")])
        counts = extend_fields(con, tmp_path, {"counts": {"fresh_field_keys": 2}})
        assert counts == {"fresh_new": 1, "cached_unconfirmed_in_refreshed_scopes": 1,
                          "freshly_confirmed_in_refreshed_scopes": 1}
        assert con.execute("SELECT count(*) FROM fields").fetchone() == (3,)
        row = con.execute("SELECT descriptions_json,description_sets_differ FROM fields "
                          "WHERE field_key='pv:pv1:close'").fetchone()
        assert set(json.loads(row[0])) == {"Daily close price", "Fresh scoped description"}
        assert row[1]
        assert con.execute("SELECT region,source_receipt FROM fresh_availability").fetchone() == ("HKG", "receipt.json")
        names = [r[0] for r in con.execute("DESCRIBE fields").fetchall()]
        item = dict(zip(names, con.execute("SELECT * FROM fields WHERE field_key='pv:pv1:close'").fetchone()))
        assert classification(item)["status"] == "ambiguous_definition"


def test_option_vectors_preserve_contract_and_source_keys_without_aggregation():
    key = "option:option2:option_contract_trading_volume"
    base = {"source": "alpaca", "symbol": "SPY261016C00625000", "underlying": "SPY",
            "expiry": date(2026, 10, 16), "strike": 625.0, "call_put": "C",
            "day": date(2026, 10, 13), "volume": 8.0}
    rows = option_values([base, {**base, "symbol": "SPY261016C00626000", "strike": 626.0, "volume": 3.0},
                         {**base, "source": "other", "volume": 4.0}], {key}, "pinned")
    assert len(rows) == 3
    assert len({r[1] for r in rows}) == 3
    assert [r[8] for r in rows] == [8.0, 3.0, 4.0]
    assert all(r[11] is None for r in rows)  # No invented historical availability.
    with pytest.raises(ValueError, match="Fractional"):
        option_values([{**base, "volume": 1.5}], {key}, "pinned")
    with pytest.raises(ValueError, match="identity"):
        option_values([{**base, "symbol": None}], {key}, "pinned")
    assert classification(field(key, types=("MATRIX",)))["status"] == "ambiguous_definition"
