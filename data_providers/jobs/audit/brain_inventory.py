"""Build a complete BRAIN mapping inventory and a bounded, source-native PV sample.

This is a reproducible delivery audit, not a claim of BRAIN value equivalence.
It only reads an immutable MarketData release and the supplied metadata bundle.
"""
import argparse
import json
import math
import re
import uuid
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path

import duckdb

from data_providers import MarketData
from data_providers.lake import connect_store, digest, literal
from data_providers.runtime import data_home

PV_COLUMNS = {name: name for name in ("open", "high", "low", "close", "volume")}
CN_OHLC_COLUMNS = ("open", "high", "low", "close")
CN_PRICES = "cn_equity_daily"
CN_PRICE_SOURCE = "sina_cn_stock_daily"
CN_PRICE_KLINE_SOURCE = "sina_cn_stock_daily_kline_api"
CN_ETF_PRICE_SOURCE = "eastmoney_etf"
CN_ETF_PRICE_SOURCE_BY_SYMBOL = {"CN:SSE:ETF:510050": "sina_etf_daily"}
CN_ETF_SHARE_VOLUME_SOURCE = "futu"
CN_ETF_SHARE_VOLUME_METHOD = "trailing_20_cn_etf_futu_share_volume_v1"
CN_ETF_VWAP_METHOD = "futu_cn_etf_daily_turnover_per_share_v1"
CN_ETF_SINA_VWAP_SOURCE = "sina_etf_daily"
CN_ETF_SINA_VWAP_METHOD = "sina_cn_etf_daily_turnover_per_share_v1"
CN_SHARE_VOLUME_SOURCE = "baostock_cn_stock_daily"
CN_SHARE_VOLUME_METHOD = "trailing_20_cn_sessions_inclusive_v1"
CN_SHARE_VOLUME_FIELD = "trailing_20_session_mean_volume"
VOLUME = "pv:pv1:volume"
VWAP = "pv:pv1:vwap"
RETURNS = "pv:pv1:returns"
CN_RETURN_METHOD = "baostock_exchange_reference_close_simple_return_v1"
CN_RETURN_FIELD = "daily_exchange_reference_close_simple_return"
CN_RETURN_CONVENTION = "simple_exchange_reference_close"
CN_VWAP_METHOD = "baostock_daily_turnover_per_share_v1"
CN_VWAP_FIELD = "daily_vwap"
CN_VOLUME_METHODS = {
    CN_SHARE_VOLUME_SOURCE: (CN_SHARE_VOLUME_METHOD, CN_VWAP_METHOD),
    CN_PRICE_SOURCE: ("trailing_20_cn_sessions_sina_share_volume_v1", "sina_daily_turnover_per_share_v1"),
}
US_VWAP_SOURCE = "alpaca_sip_raw_daily"
US_VWAP_METHOD = "alpaca_sip_native_daily_vwap_v1"
US_VWAP_METHODS = {
    US_VWAP_SOURCE: (US_VWAP_METHOD, "US:ALPACA:", "history.source_receipts: Alpaca bars[].vw"),
    "massive_grouped_raw": ("massive_grouped_unadjusted_daily_vwap_v1", "US:MASSIVE:",
                            "history.source_receipts: Massive grouped results[].vw"),
}
CAPITALIZATION = "pv:pv1:cap"
SHARESOUT = "pv:pv1:sharesout"
US_FUND_SHARES_SOURCE = "ssga_us_fund_shares_outstanding"
US_FUND_SHARES_METHOD = "ssga_published_fund_shares_outstanding_on_reported_date_v1"
US_LISTED_SHARES_SOURCE = "sec_primary_filing_listed_equity_share_class"
US_DEPOSITARY_SHARES_SOURCE = "sec_primary_filing_listed_depositary_shares"
US_DEPOSITARY_SHARES_METHOD = "sec_primary_filing_depositary_shares_at_reported_date_v1"
US_LISTED_SHARES_METHOD = "sec_primary_filing_listed_class_shares_at_context_date_v1"
US_CAPITALIZATION_SOURCE = "stockanalysis_equity_market_cap_headline_rounded_v1"
US_CAPITALIZATION_METHOD = "stockanalysis_dated_equity_cap_usd_millions_v1"
CN_DISTRIBUTIONS = "cn_equity_distribution_observations"
CN_DISTRIBUTION_SOURCE = "eastmoney_choice_cn_equity_distribution"
CN_ISSUER_DISTRIBUTION_SOURCE = "cninfo_szse_issuer_cash_distribution"
CN_EQUITY_DISTRIBUTION_SOURCES = (
    CN_ISSUER_DISTRIBUTION_SOURCE,
    "sse_issuer_cash_distribution",
    CN_DISTRIBUTION_SOURCE,
)
CASH_DIVIDEND = "pv:pv1:dividend"
STOCK_SPLIT = "pv:pv1:split"
CN_ETF_SHARE_ACTIONS = "cn_etf_share_actions"
CN_ETF_SHARE_ACTION_SOURCE = "cn_etf_issuer_share_actions"
CN_ETF_CASH_DISTRIBUTIONS = "cn_etf_cash_distributions"
CN_ETF_CASH_DISTRIBUTION_SOURCE = "cn_etf_issuer_cash_distribution"
OPTION_COLUMNS = {"option_contract_strike_price": "strike", "option_contract_trading_volume": "volume"}
OPTION_UNDERLYING_VOLUME = "option:option6:opt6_stkvolu"
OPTION_OI_FIELDS = {
    "option:option6:opt6_ioc": ("option_open_interest_call_total", "Total call option open interest"),
    "option:option6:opt6_poi": ("option_open_interest_put_total",
                               "Total put open interest, representing the number of outstanding put option contracts"),
}
OPTION_OI_SOURCE = "thetadata_v3_option_oi_prior_session_v1"
OPTION_OI_ADJUSTED_SOURCE = "thetadata_v3_option_oi_prior_session_adjusted_root_v1"
OPTION_OI_LISTING_SOURCE = "massive_options_contracts_dated_roster_v1"
OPTION_OI_METHOD = "theta_oi_total_complete_dated_massive_listed_chain_v1"
OPTION_OI_RATIO = "option:option9:pcr_oi_all"
OPTION_OI_RATIO_METHOD = "put_call_open_interest_ratio_complete_listed_chain_v1"
OPTION_OI_RATIO_DESCRIPTION = (
    "Ratio of total put option open interest to call option open interest "
    "aggregated across all option maturities for the stock"
)
CN_ETF_OPTION_FLOW = "cn_option_flow"
CN_ETF_OPTION_METHOD = "exchange_reported_etf_option_right_totals_v1"
CN_ETF_OPTION_VOLUME_MEAN = "option:option6:opt6_optvolu20davg"
CN_ETF_OPTION_VOLUME_MEAN_METHOD = "trailing_20_etf_option_sessions_inclusive_v1"
CN_ETF_OPTION_VOLUME_BROKER_SOURCE = "founder_cifco_wind_szse_etf_option_totals"
CN_ETF_OPTION_VOLUME_BROKER_METHOD = "broker_reported_etf_option_right_totals_v1"
CN_ETF_OPTION_VOLUME_MIXED_SOURCE = "szse_exchange_and_founder_cifco_wind_option_volume"
CN_ETF_OPTION_SOURCES = {
    "SSE": "sse_official_etf_option_daily_totals",
    "SZSE": "szse_official_etf_option_daily_totals",
}
CN_ETF_OPTION_FIELDS = {
    "option:option6:opt6_ioc": ("call_oi", "contracts", OPTION_OI_FIELDS["option:option6:opt6_ioc"][1]),
    "option:option6:opt6_poi": ("put_oi", "contracts", OPTION_OI_FIELDS["option:option6:opt6_poi"][1]),
    "option:option6:opt6_cvolu": (
        "call_vol", "contracts", "Today’s call option volume for all strikes for the current trading day"),
    "option:option6:opt6_pvolu": (
        "put_vol", "contracts", "Today's total put option volume across all strikes"),
    OPTION_OI_RATIO: ("pcr_oi", "ratio", OPTION_OI_RATIO_DESCRIPTION),
    "option:option9:pcr_vol_all": (
        "pcr_vol", "ratio", "Ratio of total put option volume to call option volume aggregated across all maturities, "
        "measuring short-term options flow sentiment"),
}
ADV20 = "pv:pv1:adv20"
CORPORATE_ACTION_FIELDS = {
    "pv:pv1:dividend": ("Dividend", "dividends", "amount", "source_quote_currency_per_share"),
    STOCK_SPLIT: ("Stock split ratio", "splits", "ratio", "new_shares_per_old_share"),
}


def classification(field, *, market="US", cn_share_source=CN_SHARE_VOLUME_SOURCE, cn_return_method=None,
                   us_vwap_source=US_VWAP_SOURCE, cn_etf_options=False, cn_etf_only=False):
    """Only allowlisted dataset-qualified scalar fields receive a source mapping."""
    result = {"status": "metadata_only", "dataset": None, "column": None, "units": None,
                  "convention": None, "method": None, "dependencies": [], "equivalence": "unverified",
                  "next_action": "Review exact descriptions, scopes, inputs and historical source availability"}
    if market == "CN" and cn_etf_options and field["field_key"] == CN_ETF_OPTION_VOLUME_MEAN:
        if (json.loads(field["types_json"]) != ["MATRIX"] or json.loads(field["descriptions_json"]) !=
                ["The 20-day moving average of total options trading volume for the symbol"]):
            result.update(status="ambiguous_definition", next_action="Resolve description/type variants")
        else:
            result.update(dataset=CN_ETF_OPTION_FLOW, units="contracts",
                          convention="mean_total_volume_over_20_exchange_sessions_including_sample_date",
                          method=CN_ETF_OPTION_VOLUME_MEAN_METHOD,
                          dependencies=["cn.option_flow_daily.call_vol", "cn.option_flow_daily.put_vol",
                                        "cn.source_receipts", "reference.calendar"],
                          next_action="Validate BRAIN equivalence to the local 20-session mean")
        return result
    if market == "CN" and cn_etf_options and field["field_key"] in CN_ETF_OPTION_FIELDS:
        column, units, description = CN_ETF_OPTION_FIELDS[field["field_key"]]
        if json.loads(field["types_json"]) != ["MATRIX"] or json.loads(field["descriptions_json"]) != [description]:
            result.update(status="ambiguous_definition", next_action="Resolve description/type variants")
        else:
            result.update(dataset=CN_ETF_OPTION_FLOW, column=column, units=units,
                          convention="exchange_reported_etf_option_session_totals",
                          method=CN_ETF_OPTION_METHOD,
                          dependencies=[f"cn.option_flow_daily.{column}", "cn.source_receipts"],
                          next_action="Validate BRAIN equivalence to the exchange-reported ETF option totals")
        return result
    if field["field_key"] in {f"pv:pv1:{name}" for name in PV_COLUMNS}:
        if json.loads(field["types_json"]) != ["MATRIX"] or len(json.loads(field["descriptions_json"])) != 1:
            result.update(status="ambiguous_definition", next_action="Resolve description/type variants")
        else:
            column = PV_COLUMNS[field["field_id"]]
            result.update(dataset="us_prices", column=column,
                          units="shares" if column == "volume" else "source_quote_currency",
                          convention="raw_unadjusted", method="source_native_daily_v1",
                          dependencies=["universe.prices." + column],
                          next_action="Validate BRAIN adjustment, session, currency and universe equivalence")
    elif field["field_key"] in CORPORATE_ACTION_FIELDS:
        description, table, column, units = CORPORATE_ACTION_FIELDS[field["field_key"]]
        if (json.loads(field["types_json"]) != ["MATRIX"]
                or json.loads(field["descriptions_json"]) != [description]):
            result.update(status="ambiguous_definition", next_action="Resolve description/type variants")
        else:
            result.update(dataset="us_prices", column=column, units=units,
                          convention="native_corporate_action_event",
                          method="source_native_corporate_action_v1",
                          dependencies=[f"universe.{table}.{column}"],
                          next_action="Validate BRAIN event dates, units and treatment of non-event days")
    elif field["field_key"] == ADV20:
        if (json.loads(field["types_json"]) != ["MATRIX"]
                or json.loads(field["descriptions_json"]) != ["Average daily volume in past 20 days"]):
            result.update(status="ambiguous_definition", next_action="Resolve description/type variants")
        else:
            result.update(dataset="us_prices", column="volume", units="shares",
                          convention="raw_unadjusted", method="trailing_20_us_sessions_inclusive_v1",
                          dependencies=["universe.prices.volume", "reference.calendar"],
                          next_action="Validate BRAIN window endpoint, adjustment and universe equivalence")
    elif field["field_key"] in {f"option:option2:{name}" for name in OPTION_COLUMNS}:
        if json.loads(field["types_json"]) != ["VECTOR"] or len(json.loads(field["descriptions_json"])) != 1:
            result.update(status="ambiguous_definition", next_action="Resolve description/type variants")
        else:
            column = OPTION_COLUMNS[field["field_id"]]
            result.update(dataset="us_option_bars", column=column,
                          units="contracts" if column == "volume" else "source_quote_currency",
                          convention="source_reported_contract_adjustment_unknown", method="source_native_option_daily_v1",
                          dependencies=["option_bars.symbol", "option_bars.day", "option_bars." + column],
                          next_action="Validate BRAIN scope and adjusted deliverables; preserve source-qualified vector keys")
    elif field["field_key"] == "option:option6:opt6_30div":
        result.update(status="ambiguous_definition",
                      next_action="Resolve 30-day identifier versus saved 20-day description")
    elif field["field_key"] == "option:option1:opt1_price_close_ini":
        result.update(dependencies=["raw underlying stock close", "stable historical option vector keys"],
                      next_action="Align underlying stock close to option records; never interpret as option premium")
    elif field["field_key"] == OPTION_UNDERLYING_VOLUME:
        description = "Total stock trading volume for the underlying asset, measured in shares"
        if json.loads(field["types_json"]) != ["MATRIX"] or json.loads(field["descriptions_json"]) != [description]:
            result.update(status="ambiguous_definition", next_action="Resolve description/type variants")
        else:
            result.update(dataset="us_prices", column="volume", units="shares",
                          convention="raw_unadjusted", method="source_native_daily_v1",
                          dependencies=["universe.prices.volume"],
                          next_action="Validate BRAIN session and option-underlying universe equivalence")
    elif market == "US" and field["field_key"] in OPTION_OI_FIELDS:
        indicator, description = OPTION_OI_FIELDS[field["field_key"]]
        if json.loads(field["types_json"]) != ["MATRIX"] or json.loads(field["descriptions_json"]) != [description]:
            result.update(status="ambiguous_definition", next_action="Resolve description/type variants")
        else:
            result.update(dataset="daily_indicators", column=indicator, units="contracts",
                          convention="reported_open_interest_at_effective_session_close", method=OPTION_OI_METHOD,
                          dependencies=["history.option_research_observations", "history.source_receipts"],
                          next_action="Validate BRAIN listing scope and treatment of adjusted contracts")
    elif market == "US" and field["field_key"] == OPTION_OI_RATIO:
        if json.loads(field["types_json"]) != ["MATRIX"] or json.loads(field["descriptions_json"]) != [OPTION_OI_RATIO_DESCRIPTION]:
            result.update(status="ambiguous_definition", next_action="Resolve description/type variants")
        else:
            result.update(dataset="daily_indicators", units="ratio",
                          convention="put_contracts_divided_by_call_contracts_at_effective_session_close",
                          method=OPTION_OI_RATIO_METHOD, dependencies=[entry[0] for entry in OPTION_OI_FIELDS.values()],
                          next_action="Validate BRAIN listing scope and treatment of adjusted contracts")
    elif field["field_key"] == RETURNS:
        if market == "CN" and cn_return_method == CN_RETURN_METHOD:
            if (json.loads(field["types_json"]) != ["MATRIX"]
                    or json.loads(field["descriptions_json"]) != ["Daily returns"]):
                result.update(status="ambiguous_definition", next_action="Resolve description/type variants")
            else:
                result.update(dataset="daily_indicators", column="value", units="fraction",
                              convention=CN_RETURN_CONVENTION, method=CN_RETURN_METHOD,
                              dependencies=["cn.equity_daily.close", "cn.source_receipts: BaoStock preclose"],
                              next_action="Validate BRAIN return convention and universe equivalence")
        else:
            result.update(dependencies=["consecutive source prices", "corporate actions", "return convention"],
                          next_action="Resolve price versus total return and adjustment conventions before calculation")
    elif field["field_key"] == CAPITALIZATION and market == "US":
        if (json.loads(field["types_json"]) != ["MATRIX"]
                or json.loads(field["descriptions_json"]) != ["Daily market capitalization (in millions)"]):
            result.update(status="ambiguous_definition", next_action="Resolve description/type variants")
        else:
            result.update(dataset="capitalization_observations", column="value", units="USD_millions",
                          convention="source_rounded_equity_market_cap_at_effective_date",
                          method=US_CAPITALIZATION_METHOD,
                          dependencies=["history.capitalization_observations.value",
                                        "history.capitalization_observations.currency",
                                        "history.capitalization_observations.effective_date",
                                        "history.source_receipts"],
                          next_action="Verify remaining effective dates, historical availability and BRAIN equivalence")
    elif field["field_key"] == SHARESOUT and market == "US":
        if (json.loads(field["types_json"]) != ["MATRIX"]
                or json.loads(field["descriptions_json"]) != ["Daily outstanding shares (in millions)"]):
            result.update(status="ambiguous_definition", next_action="Resolve description/type variants")
        else:
            result.update(dataset="daily_indicators",column="value",units="shares_millions",
                          method="source_reported_listing_share_count_v1",convention="shares_at_reported_date",
                          dependencies=["history.daily_indicators: fund_shares_outstanding, listed_class_shares_outstanding or listed_depositary_shares_outstanding",
                                        "history.source_receipts: sponsor page or SEC primary filing"],
                          next_action="Verify remaining dates and listing-level share counts")
    elif field["field_key"] == VWAP:
        if (json.loads(field["types_json"]) != ["MATRIX"]
                or json.loads(field["descriptions_json"]) != ["Daily volume weighted average price"]):
            if market == "CN":
                result.update(status="ambiguous_definition", next_action="Resolve description/type variants")
        elif market == "CN":
            result.update(dataset="daily_indicators", column="value", units="CNY_per_share",
                          convention="raw_unadjusted", method=CN_VOLUME_METHODS[cn_share_source][1],
                          dependencies=["cn.equity_daily.turnover_native", "cn.equity_daily.volume_native",
                                        "cn.equity_daily.volume_unit"],
                          next_action="Validate BRAIN trade eligibility, adjustments and universe equivalence")
        else:
            method, _, dependency = US_VWAP_METHODS[us_vwap_source]
            result.update(dataset="daily_indicators", column="value", units="USD_per_share",
                          convention="raw_unadjusted", method=method,
                          dependencies=[dependency],
                          next_action="Validate BRAIN trade eligibility, adjustments and universe equivalence")
    if market == "CN" and result["dataset"] is not None:
        key = field["field_key"]
        if key == CASH_DIVIDEND:
            distributions = CN_ETF_CASH_DISTRIBUTIONS if cn_etf_only else CN_DISTRIBUTIONS
            result.update(dataset=distributions, column="gross_cash_cny_per_10",
                          units="CNY_per_share", convention="implemented_gross_cash_dividend",
                          method="cn_implemented_cash_dividend_per_share_v1",
                          dependencies=[f"reference.{distributions}.gross_cash_cny_per_10"])
        elif key == STOCK_SPLIT and cn_etf_options:
            result.update(dataset=CN_ETF_SHARE_ACTIONS, column="new_shares_per_old_share",
                          convention="issuer_share_conversion_date", method="cn_etf_issuer_share_conversion_v1",
                          dependencies=[f"reference.{CN_ETF_SHARE_ACTIONS}", "reference.source_receipts"])
        elif key in {f"pv:pv1:{name}" for name in CN_OHLC_COLUMNS}:
            result.update(dataset=CN_PRICES, dependencies=[f"cn.equity_daily.{result['column']}"])
        elif key == VOLUME or (key == OPTION_UNDERLYING_VOLUME and cn_etf_options):
            result.update(dataset=CN_PRICES, column="volume_native",
                          dependencies=["cn.equity_daily.volume_native", "cn.equity_daily.volume_unit"])
        elif key == ADV20:
            result.update(dataset="daily_indicators", column="value",
                          method=CN_ETF_SHARE_VOLUME_METHOD if cn_etf_only else CN_VOLUME_METHODS[cn_share_source][0],
                          dependencies=["history.daily_indicators.value", "reference.calendar"])
        elif key == VWAP and cn_etf_only:
            result.update(method=CN_ETF_VWAP_METHOD)
        elif key not in {RETURNS, VWAP}:
            result.update(dataset=None, column=None, units=None, convention=None, method=None,
                          dependencies=[], next_action="Validate a mainland source and its field definition")
    return result


def verify_catalog(catalog):
    catalog = Path(catalog).resolve()
    manifest = json.loads((catalog / "manifest.json").read_text())
    for name, expected in manifest["sha256"].items():
        path = (catalog / name).resolve()
        if not path.is_relative_to(catalog) or digest(path) != expected:
            raise ValueError("Catalog checksum mismatch or unsafe path: " + name)
    return catalog, manifest


def extend_fields(con, fresh_catalog, manifest):
    """Retain both definition sets; absent scoped keys are never deleted."""
    con.execute("ALTER TABLE fields RENAME TO cached_fields")
    con.execute("CREATE TABLE fresh_fields AS SELECT * FROM read_parquet(?)",
                [str(fresh_catalog / "fields.parquet")])
    rows, keys = con.execute("SELECT count(*),count(DISTINCT field_key) FROM fresh_fields").fetchone()
    if rows != keys or rows != manifest["counts"]["fresh_field_keys"]:
        raise ValueError("Incomplete or duplicate fresh field-key inventory")
    con.execute("""
        CREATE TABLE fields AS
        SELECT coalesce(c.field_key,f.field_key) field_key,
               coalesce(c.category_id,f.category_id) category_id,
               coalesce(c.dataset_id,f.dataset_id) dataset_id,
               coalesce(c.field_id,f.field_id) field_id,
               to_json(list_sort(list_distinct(list_concat(
                   from_json(coalesce(c.descriptions_json,'[]'),'["VARCHAR"]'),
                   from_json(coalesce(f.descriptions_json,'[]'),'["VARCHAR"]'))))) descriptions_json,
               to_json(list_sort(list_distinct(list_concat(
                   from_json(coalesce(c.types_json,'[]'),'["VARCHAR"]'),
                   from_json(coalesce(f.types_json,'[]'),'["VARCHAR"]'))))) types_json,
               c.descriptions_json cached_descriptions_json, f.descriptions_json fresh_descriptions_json,
               CASE WHEN c.field_key IS NULL THEN 'fresh_new'
                    WHEN f.field_key IS NULL THEN 'cached_unconfirmed_in_refreshed_scopes'
                    ELSE 'freshly_confirmed_in_refreshed_scopes' END metadata_status,
               c.field_key IS NOT NULL AND f.field_key IS NOT NULL AND
                   list_sort(from_json(c.descriptions_json,'["VARCHAR"]')) <>
                   list_sort(from_json(f.descriptions_json,'["VARCHAR"]')) description_sets_differ
        FROM cached_fields c FULL OUTER JOIN fresh_fields f USING(field_key)
    """)
    # Raw scoped rows keep independent retrieval times and original response references.
    con.execute("CREATE TABLE fresh_availability AS SELECT * FROM read_parquet(?)",
                [str(fresh_catalog / "availability.parquet")])
    return dict(con.execute("SELECT metadata_status,count(*) FROM fields GROUP BY 1").fetchall())


def option_values(rows, mapped_keys, release):
    result = []
    for row in rows:
        if not row["source"] or not row["symbol"] or not row["underlying"]:
            raise ValueError("Missing stable option vector identity")
        for field, column in OPTION_COLUMNS.items():
            key = "option:option2:" + field
            if key not in mapped_keys or row[column] is None:
                continue
            value = row[column]
            if not math.isfinite(value) or value < 0 or (column == "strike" and value == 0):
                raise ValueError("Invalid option sample value")
            if column == "volume" and value != int(value):
                raise ValueError("Fractional contract volume requires source investigation")
            result.append((key, row["source"] + ":" + row["symbol"], row["symbol"], row["underlying"],
                           row["expiry"], row["strike"], row["call_put"], row["day"], value,
                           "contracts" if column == "volume" else "source_quote_currency", row["source"],
                           None, None, release, "source_native_option_daily_v1",
                           "brain_equivalence_unverified;contract_adjustment_unknown;availability_unknown"))
    return result


def corporate_action_sample(client, symbols, start, end, mapped_keys):
    values = []
    with connect_store(client.home, "universe", release=client.release.id) as source:
        for key, (_, table, column, units) in CORPORATE_ACTION_FIELDS.items():
            if key not in mapped_keys:
                continue
            # Multiple native events on one day have no defined scalar aggregation.
            rows = source.execute(f"""SELECT symbol,date,min({column}) FROM {table}
                WHERE symbol=ANY(?) AND date BETWEEN ? AND ? GROUP BY symbol,date
                HAVING count(*)=1 ORDER BY symbol,date""", [list(symbols), start, end]).fetchall()
            for symbol, day, value in rows:
                if value is not None and math.isfinite(value) and value > 0:
                    values.append((key, symbol, day, value, units, "yahoo", "us_prices",
                                   "native_corporate_action_event", None, None,
                                   "source_native_corporate_action_v1", client.release.id,
                                   "source_native;brain_equivalence_unverified;availability_unknown"))
    return values


def average_volume_sample(client, symbols, start, end):
    with connect_store(client.home, "reference", release=client.release.id) as reference:
        before = reference.execute("""SELECT DISTINCT day FROM calendar
            WHERE venue='US' AND is_open AND day<? ORDER BY day DESC LIMIT 19""", [start]).fetchall()
        current = reference.execute("""SELECT DISTINCT day FROM calendar
            WHERE venue='US' AND is_open AND day BETWEEN ? AND ? ORDER BY day""", [start, end]).fetchall()
    days = [day for day, in reversed(before)] + [day for day, in current]
    if len(days) < 20:
        return []
    prices = client.read("us_prices", symbols=list(symbols), start=days[0], end=end,
                         columns=["symbol", "date", "volume"])
    indexed = {(row["symbol"], row["date"]): row["volume"] for row in prices}
    if len(indexed) != len(prices):
        raise ValueError("Duplicate daily volume inputs")
    values = []
    for i in range(19, len(days)):
        window = days[i-19:i+1]
        for symbol in symbols:
            volumes = [indexed.get((symbol, day)) for day in window]
            if all(v is not None and math.isfinite(v) and v >= 0 for v in volumes):
                values.append((ADV20, symbol, days[i], sum(volumes) / 20, "shares", "yahoo",
                               "us_prices", "raw_unadjusted", None, None,
                               "trailing_20_us_sessions_inclusive_v1", client.release.id,
                               "brain_equivalence_unverified;availability_unknown"))
    return values


def cn_raw_price_values(rows, mapped_keys, release):
    values, lineage = [], []
    for row in rows:
        for column in CN_OHLC_COLUMNS:
            key = f"pv:pv1:{column}"
            value = row[column]
            if key not in mapped_keys or value is None:
                continue
            if not math.isfinite(value) or value <= 0:
                raise ValueError("Invalid mainland raw price")
            values.append((key, row["instrument_id"], row["day"], value, "source_quote_currency",
                           row["source"], CN_PRICES, "raw_unadjusted", None, None,
                           "source_native_daily_v1", release,
                           "source_native;brain_equivalence_unverified;availability_unknown"))
            lineage.append((key, row["instrument_id"], row["day"], row["source_receipt_id"],
                            row["provenance_status"]))
    return values, lineage


def cn_share_volume_values(rows, keys, release):
    values, lineage = [], []
    for row in rows:
        if row["adjustment"] != "raw" or row["volume_unit"] != "shares":
            continue
        value = row["volume_native"]
        if value is None or not math.isfinite(value) or value <= 0 or value != int(value):
            raise ValueError("Invalid mainland share volume")
        for key in keys:
            values.append((key, row["instrument_id"], row["day"], value, "shares",
                           row["source"], CN_PRICES, "raw_unadjusted", None, None,
                           "source_native_daily_v1", release,
                           "source_native;brain_equivalence_unverified;availability_unknown"))
            lineage.append((key, row["instrument_id"], row["day"], row["source_receipt_id"],
                            row["provenance_status"]))
    return values, lineage


def cn_etf_cash_sample(client, symbols, start, end, mapped_keys, *, futu_prices=False):
    if not symbols:
        return [], [], []
    symbols_by_source = {}
    if any(f"pv:pv1:{column}" in mapped_keys for column in CN_OHLC_COLUMNS):
        for symbol in symbols:
            source = (CN_ETF_SHARE_VOLUME_SOURCE if futu_prices else
                      CN_ETF_PRICE_SOURCE_BY_SYMBOL.get(symbol, CN_ETF_PRICE_SOURCE))
            symbols_by_source.setdefault(source, []).append(symbol)
    rows = [
        row for source, tickers in symbols_by_source.items()
        for row in client.read_tagged(CN_PRICES, symbols=tickers, start=start, end=end, source=source)
        if row["adjustment"] == "raw"
    ]
    values, lineage = cn_raw_price_values(rows, mapped_keys, client.release.id)
    volume_keys = sorted({VOLUME, OPTION_UNDERLYING_VOLUME}.intersection(mapped_keys))
    if volume_keys:
        reuse_price_rows = futu_prices and bool(symbols_by_source)
        volumes = rows if reuse_price_rows else client.read_tagged(
            CN_PRICES, symbols=list(symbols), start=start, end=end, source=CN_ETF_SHARE_VOLUME_SOURCE)
        volume_values, volume_lineage = cn_share_volume_values(volumes, volume_keys, client.release.id)
        values.extend(volume_values)
        lineage.extend(volume_lineage)
        if not reuse_price_rows:
            rows.extend(row for row in volumes if row["adjustment"] == "raw" and row["volume_unit"] == "shares")
    return rows, values, lineage


def cn_etf_cash_aggregate_sample(client, symbols, start, end, mapped_keys):
    methods = {CN_ETF_SHARE_VOLUME_METHOD: (ADV20, CN_SHARE_VOLUME_FIELD, "shares"),
               CN_ETF_VWAP_METHOD: (VWAP, CN_VWAP_FIELD, "CNY_per_share"),
               CN_ETF_SINA_VWAP_METHOD: (VWAP, CN_VWAP_FIELD, "CNY_per_share")}
    values, lineage = [], []
    if not symbols or not {ADV20, VWAP}.intersection(mapped_keys):
        return values, lineage
    if "daily_indicators" not in client.release.manifest["stores"]["history"]["tables"]:
        return values, lineage
    sources = [(CN_ETF_SHARE_VOLUME_SOURCE, {CN_ETF_SHARE_VOLUME_METHOD, CN_ETF_VWAP_METHOD})]
    if VWAP in mapped_keys:
        sources.append((CN_ETF_SINA_VWAP_SOURCE, {CN_ETF_SINA_VWAP_METHOD}))
    futu_vwap = set()
    for source, allowed in sources:
        for row in client.read("daily_indicators", symbols=list(symbols), start=start, end=end, source=source):
            method = row["method_id"]
            if method not in allowed:
                continue
            key, field, units = methods[method]
            symbol, day = row["instrument_id"], row["day"]
            if key not in mapped_keys or (method == CN_ETF_SINA_VWAP_METHOD and (symbol, day) in futu_vwap):
                continue
            receipt = json.loads(row["lineage"]).get("source_receipt_id")
            value = row["value"]
            if (row["field_id"] != field or row["units"] != units or not receipt
                    or value is None or not math.isfinite(value) or value <= 0):
                raise ValueError(f"Invalid {source} ETF cash aggregate or receipt")
            if method == CN_ETF_VWAP_METHOD:
                futu_vwap.add((symbol, day))
            values.append((key, symbol, day, value, units, source,
                           "daily_indicators", "raw_unadjusted", None, None, method, client.release.id,
                           "derived_from_native_cash_bars;brain_equivalence_unverified;availability_unknown"))
            lineage.append((key, symbol, day, receipt, "recorded_source_unlinked"))
    return values, lineage


def cn_etf_share_action_sample(client, symbols, start, end, mapped_keys):
    if not symbols or STOCK_SPLIT not in mapped_keys:
        return [], []
    if CN_ETF_SHARE_ACTIONS not in client.release.manifest["stores"]["reference"]["tables"]:
        return [], []
    values, lineage = [], []
    for row in client.read(CN_ETF_SHARE_ACTIONS, symbols=list(symbols), start=start, end=end,
                           source=CN_ETF_SHARE_ACTION_SOURCE):
        if row["action_type"] == "initial_conversion":
            continue
        ratio = float(row["new_shares_per_old_share"])
        receipt = row["receipt_id"]
        if not math.isfinite(ratio) or ratio <= 0 or not receipt or row["provenance_status"] != "raw_checksum_verified":
            raise ValueError("Invalid ETF share action or receipt")
        key = STOCK_SPLIT, row["instrument_id"], row["action_date"]
        values.append((*key, ratio, "new_shares_per_old_share", CN_ETF_SHARE_ACTION_SOURCE,
                       CN_ETF_SHARE_ACTIONS, "issuer_share_conversion_date", row["available_at"], None,
                       "cn_etf_issuer_share_conversion_v1", client.release.id, "issuer_reported;brain_equivalence_unverified"))
        lineage.append((*key, receipt, row["provenance_status"]))
    return values, lineage


def cn_etf_cash_distribution_sample(client, symbols, start, end, mapped_keys):
    if not symbols or CASH_DIVIDEND not in mapped_keys:
        return [], []
    if CN_ETF_CASH_DISTRIBUTIONS not in client.release.manifest["stores"]["reference"]["tables"]:
        return [], []
    values, lineage = [], []
    for row in client.read(CN_ETF_CASH_DISTRIBUTIONS, symbols=list(symbols), start=start, end=end,
                           source=CN_ETF_CASH_DISTRIBUTION_SOURCE):
        amount = float(row["gross_cash_cny_per_10"] * Decimal("0.1"))
        receipt = row["receipt_id"]
        if not math.isfinite(amount) or amount <= 0 or not receipt or row["provenance_status"] != "raw_checksum_verified":
            raise ValueError("Invalid ETF cash distribution or receipt")
        key = CASH_DIVIDEND, row["instrument_id"], row["ex_date"]
        values.append((*key, amount, "CNY_per_share", CN_ETF_CASH_DISTRIBUTION_SOURCE,
                       CN_ETF_CASH_DISTRIBUTIONS, row["share_basis"], row["available_at"], None,
                       "cn_implemented_cash_dividend_per_share_v1", client.release.id,
                       "issuer_reported;brain_equivalence_unverified"))
        lineage.append((*key, receipt, row["provenance_status"]))
    return values, lineage


def cn_equity_sample(client, symbols, start, end, mapped_keys, *,
                     share_source=CN_SHARE_VOLUME_SOURCE, sina_kline_complement=False):
    adv_method, vwap_method = CN_VOLUME_METHODS[share_source]
    raw = [row for row in client.read_tagged(CN_PRICES, symbols=list(symbols), start=start,
                                            end=end, source=CN_PRICE_SOURCE)
           if row["adjustment"] == "raw"]
    price_rows = raw
    values, lineage = cn_raw_price_values(raw, mapped_keys, client.release.id)
    if sina_kline_complement and any(f"pv:pv1:{column}" in mapped_keys for column in CN_OHLC_COLUMNS):
        primary_keys = {(row["instrument_id"], row["day"]) for row in raw}
        candidates = [row for row in client.read_tagged(
            CN_PRICES, symbols=list(symbols), start=start, end=end, source=CN_PRICE_KLINE_SOURCE)
            if row["adjustment"] == "raw" and (row["instrument_id"], row["day"]) not in primary_keys
            and row["source_receipt_id"]]
        if candidates and "source_receipts" in client.release.manifest["stores"]["cn"]["tables"]:
            with connect_store(client.home, "cn", release=client.release.id) as con:
                receipt_keys = set(con.execute("""
                    SELECT receipt_id,json_extract_string(native_parameters,'$.instrument_id'),
                           json_extract_string(native_parameters,'$.day')
                    FROM source_receipts WHERE datasource_tag=? AND receipt_id=ANY(?)
                    AND provenance_status='raw_checksum_verified'
                    AND raw_sha256 IS NOT NULL AND original_receipt_sha256 IS NOT NULL
                    AND json_extract_string(native_parameters,'$.adjustment')='raw'
                """, [CN_PRICE_KLINE_SOURCE, [row["source_receipt_id"] for row in candidates]]).fetchall())
            complement = [row for row in candidates if
                          (row["source_receipt_id"], row["instrument_id"], str(row["day"])) in receipt_keys]
            price_rows = raw + complement
            extra_values, extra_lineage = cn_raw_price_values(complement, mapped_keys, client.release.id)
            values.extend(extra_values)
            lineage.extend(extra_lineage)
    if VOLUME in mapped_keys:
        volumes = raw if share_source == CN_PRICE_SOURCE else client.read_tagged(
            CN_PRICES, symbols=list(symbols), start=start, end=end, source=share_source)
        volume_values, volume_lineage = cn_share_volume_values(volumes, [VOLUME], client.release.id)
        values.extend(volume_values)
        lineage.extend(volume_lineage)
    if {ADV20, VWAP}.intersection(mapped_keys) and "daily_indicators" in client.release.manifest["stores"]["history"]["tables"]:
        for row in client.read("daily_indicators", symbols=list(symbols), start=start,
                               end=end, source=share_source):
            if (VWAP in mapped_keys and row["method_id"] == vwap_method
                    and row["field_id"] == CN_VWAP_FIELD):
                receipt = json.loads(row["lineage"])["source_receipt_id"]
                if row["units"] != "CNY_per_share" or not receipt or not math.isfinite(row["value"]) or row["value"] <= 0:
                    raise ValueError("Invalid mainland VWAP or source lineage")
                values.append((VWAP, row["instrument_id"], row["day"], row["value"], row["units"],
                               share_source, "daily_indicators", "raw_unadjusted", None, None,
                               vwap_method, client.release.id,
                               "source_native_daily_aggregates;brain_equivalence_unverified;availability_unknown"))
                lineage.append((VWAP, row["instrument_id"], row["day"], receipt, "recorded_source_unlinked"))
                continue
            if ADV20 not in mapped_keys or row["method_id"] != adv_method or row["field_id"] != CN_SHARE_VOLUME_FIELD:
                continue
            details = json.loads(row["lineage"])
            if share_source == CN_PRICE_SOURCE:
                receipt = details.get("source_receipt_id")
                if (not receipt or details.get("sessions") != 20 or not details.get("calendar_receipt_id")
                        or details.get("window_end") != str(row["day"]) or not details.get("window_start")):
                    raise ValueError("Incomplete Sina volume window lineage")
            else:
                receipts = details.get("input_receipt_ids", [])
                if len(receipts) != 20 or not all(receipts):
                    raise ValueError("Incomplete mainland average-volume lineage")
                receipt = receipts[-1]
            value = row["value"]
            if row["units"] != "shares" or value is None or not math.isfinite(value) or value <= 0:
                raise ValueError("Invalid mainland average volume")
            values.append((ADV20, row["instrument_id"], row["day"], value, "shares",
                           share_source, "daily_indicators", "raw_unadjusted", None, None,
                           adv_method, client.release.id,
                           "complete_raw_exchange_sessions;brain_equivalence_unverified;availability_unknown"))
            lineage.append((ADV20, row["instrument_id"], row["day"], receipt, "recorded_source_unlinked"))
    if CASH_DIVIDEND not in mapped_keys or CN_DISTRIBUTIONS not in client.release.manifest[
            "stores"]["reference"]["tables"]:
        return price_rows, values, lineage
    events = {}
    for source in CN_EQUITY_DISTRIBUTION_SOURCES:
        for row in client.read_tagged(CN_DISTRIBUTIONS, symbols=list(symbols), start=start,
                                      end=end, source=source):
            if row["gross_cash_cny_per_10"] and row["gross_cash_cny_per_10"] > 0:
                key = row["instrument_id"], row["ex_date"]
                events.setdefault(key, {}).setdefault(source, []).append(row)
    for (symbol, day), reports_by_source in events.items():
        if any(len(reports) != 1 for reports in reports_by_source.values()):
            continue
        observations = [reports[0] for reports in reports_by_source.values()]
        if len({row["gross_cash_cny_per_10"] for row in observations}) != 1:
            continue
        if any(not row["source_receipt_id"] or row["provenance_status"] != "raw_checksum_verified"
               for row in observations):
            raise ValueError("Missing verified mainland dividend source receipt")
        row = observations[0]
        value = float(row["gross_cash_cny_per_10"] * Decimal("0.1"))
        values.append((CASH_DIVIDEND, symbol, day, value, "CNY_per_share", row["source"],
                       CN_DISTRIBUTIONS, "implemented_gross_cash_dividend", None, None,
                       "cn_implemented_cash_dividend_per_share_v1", client.release.id,
                       "source_native;brain_equivalence_unverified;availability_unknown"))
        lineage.append((CASH_DIVIDEND, symbol, day, row["source_receipt_id"], row["provenance_status"]))
    return price_rows, values, lineage


def cn_reference_return_sample(client, symbols, start, end):
    history = client.release.manifest["stores"].get("history", {}).get("tables", {})
    if "daily_indicators" not in history:
        return [], []
    values, lineage = [], []
    for row in client.read("daily_indicators", symbols=list(symbols), start=start, end=end,
                           source=CN_SHARE_VOLUME_SOURCE):
        if row["method_id"] != CN_RETURN_METHOD or row["field_id"] != CN_RETURN_FIELD:
            continue
        native = json.loads(row["lineage"])
        close = native.get("raw_close_cny")
        reference = native.get("native_reference_close_cny")
        receipt = native.get("source_receipt_id")
        value = row["value"]
        if (row["units"] != "fraction" or not receipt or close is None or reference is None
                or not math.isfinite(close) or not math.isfinite(reference) or min(close, reference) <= 0
                or value is None or not math.isfinite(value) or value <= -1
                or abs(value - (close / reference - 1)) > 1e-12):
            raise ValueError("Invalid BaoStock exchange-reference return or native inputs")
        values.append((RETURNS, row["instrument_id"], row["day"], value, "fraction",
                       CN_SHARE_VOLUME_SOURCE, "daily_indicators", CN_RETURN_CONVENTION, None, None,
                       CN_RETURN_METHOD, client.release.id,
                       "exchange_reference_close;brain_equivalence_unverified;availability_unknown"))
        lineage.append((RETURNS, row["instrument_id"], row["day"], receipt, "recorded_source_unlinked"))
    return values, lineage


def verify_cn_samples(con, release, symbols, start, end, mapped_keys, *,
                      share_source=CN_SHARE_VOLUME_SOURCE, etfs=(), etf_futu_prices=False,
                      sina_kline_complement=False):
    adv_method, vwap_method = CN_VOLUME_METHODS[share_source]
    adv_receipt = "$.source_receipt_id" if share_source == CN_PRICE_SOURCE else "$.input_receipt_ids[19]"
    con.execute("CREATE TEMP TABLE cn_sample_symbols AS SELECT unnest(?::VARCHAR[]) AS instrument_id",
                [list(symbols)])
    price_symbols = [*symbols, *etfs]
    price_sources = [CN_PRICE_SOURCE for _ in symbols] + [
        CN_ETF_SHARE_VOLUME_SOURCE if etf_futu_prices else
        CN_ETF_PRICE_SOURCE_BY_SYMBOL.get(symbol, CN_ETF_PRICE_SOURCE) for symbol in etfs
    ]
    con.execute("CREATE TEMP TABLE cn_price_symbols AS SELECT unnest(?) AS instrument_id,unnest(?) AS source",
                [price_symbols, price_sources])
    scope = f"BETWEEN DATE {literal(str(start))} AND DATE {literal(str(end))}"
    actual = """SELECT symbol,session_date,value,source_receipt_id FROM sample_values
                JOIN sample_lineage USING(field_key,symbol,session_date) WHERE field_key=?"""

    def verify(key, expected, *, dataset=None):
        sample = actual if dataset is None else actual + f" AND dataset={literal(dataset)}"
        for left, right in ((sample, expected), (expected, sample)):
            if con.execute(f"SELECT count(*) FROM (({left}) EXCEPT ALL ({right}))", [key]).fetchone()[0]:
                raise ValueError(f"Mainland sample source equality failed for {key}")

    con.execute("CREATE TEMP VIEW pinned_cn_prices AS " + release.query("cn", "equity_daily"))
    use_kline = sina_kline_complement and "source_receipts" in release.manifest["stores"]["cn"]["tables"]
    if use_kline:
        con.execute("CREATE TEMP VIEW pinned_cn_kline_receipts AS " + release.query("cn", "source_receipts"))
    for column in CN_OHLC_COLUMNS:
        key = f"pv:pv1:{column}"
        if key in mapped_keys:
            expected = f"""SELECT instrument_id,day,{column},receipt_reference FROM pinned_cn_prices
                JOIN cn_price_symbols USING(instrument_id,source) WHERE adjustment='raw' AND day {scope}
                AND {column} IS NOT NULL"""
            if use_kline:
                expected += f""" UNION ALL
                    SELECT k.instrument_id,k.day,k.{column},k.receipt_reference FROM pinned_cn_prices k
                    JOIN cn_sample_symbols USING(instrument_id)
                    JOIN pinned_cn_kline_receipts r ON k.receipt_reference=r.receipt_id AND k.source=r.datasource_tag
                    WHERE k.source={literal(CN_PRICE_KLINE_SOURCE)} AND k.adjustment='raw' AND k.day {scope}
                      AND k.{column} IS NOT NULL AND r.provenance_status='raw_checksum_verified'
                      AND r.raw_sha256 IS NOT NULL AND r.original_receipt_sha256 IS NOT NULL
                      AND json_extract_string(r.native_parameters,'$.instrument_id')=k.instrument_id
                      AND json_extract_string(r.native_parameters,'$.day')=k.day::VARCHAR
                      AND json_extract_string(r.native_parameters,'$.adjustment')='raw'
                      AND NOT EXISTS (SELECT 1 FROM pinned_cn_prices p WHERE p.instrument_id=k.instrument_id
                          AND p.day=k.day AND p.adjustment='raw' AND p.source={literal(CN_PRICE_SOURCE)})"""
            verify(key, expected)
    etf_volumes = f"""SELECT instrument_id,day,volume_native,receipt_reference FROM pinned_cn_prices
        WHERE adjustment='raw' AND day {scope} AND volume_unit='shares'
        AND source={literal(CN_ETF_SHARE_VOLUME_SOURCE)}
        AND instrument_id IN (SELECT instrument_id FROM cn_price_symbols WHERE split_part(instrument_id,':',3)='ETF')"""
    if VOLUME in mapped_keys:
        verify(VOLUME, f"""SELECT instrument_id,day,volume_native,receipt_reference FROM pinned_cn_prices
            JOIN cn_sample_symbols USING(instrument_id) WHERE adjustment='raw' AND day {scope}
            AND source={literal(share_source)} AND volume_unit='shares'
            UNION ALL {etf_volumes}""")
    if OPTION_UNDERLYING_VOLUME in mapped_keys:
        verify(OPTION_UNDERLYING_VOLUME, etf_volumes)
    has_indicators = "daily_indicators" in release.manifest["stores"]["history"]["tables"]
    if {ADV20, RETURNS, VWAP}.intersection(mapped_keys) and has_indicators:
        con.execute("CREATE TEMP VIEW pinned_cn_indicators AS " + release.query("history", "daily_indicators"))
    if ADV20 in mapped_keys and has_indicators:
        verify(ADV20, f"""SELECT instrument_id,day,value,
            json_extract_string(lineage,{literal(adv_receipt)}) FROM pinned_cn_indicators
            JOIN cn_sample_symbols USING(instrument_id) WHERE day {scope}
            AND source={literal(share_source)} AND method_id={literal(adv_method)}
            AND field_id={literal(CN_SHARE_VOLUME_FIELD)} AND units='shares'
            UNION ALL SELECT instrument_id,day,value,json_extract_string(lineage,'$.source_receipt_id')
            FROM pinned_cn_indicators WHERE day {scope} AND source={literal(CN_ETF_SHARE_VOLUME_SOURCE)}
            AND method_id={literal(CN_ETF_SHARE_VOLUME_METHOD)}
            AND field_id={literal(CN_SHARE_VOLUME_FIELD)} AND units='shares'
            AND instrument_id IN (SELECT instrument_id FROM cn_price_symbols WHERE split_part(instrument_id,':',3)='ETF')""")
    if VWAP in mapped_keys and has_indicators:
        verify(VWAP, f"""SELECT instrument_id,day,value,
            json_extract_string(lineage,'$.source_receipt_id') FROM pinned_cn_indicators
            JOIN cn_sample_symbols USING(instrument_id) WHERE day {scope}
            AND source={literal(share_source)} AND method_id={literal(vwap_method)}
            AND field_id={literal(CN_VWAP_FIELD)} AND units='CNY_per_share'
            UNION ALL SELECT instrument_id,day,value,receipt FROM (
              SELECT instrument_id,day,value,json_extract_string(lineage,'$.source_receipt_id') AS receipt
              FROM pinned_cn_indicators WHERE day {scope}
            AND ((source={literal(CN_ETF_SHARE_VOLUME_SOURCE)} AND method_id={literal(CN_ETF_VWAP_METHOD)})
              OR (source={literal(CN_ETF_SINA_VWAP_SOURCE)} AND method_id={literal(CN_ETF_SINA_VWAP_METHOD)}))
            AND field_id={literal(CN_VWAP_FIELD)} AND units='CNY_per_share'
            AND instrument_id IN (SELECT instrument_id FROM cn_price_symbols WHERE split_part(instrument_id,':',3)='ETF')
              QUALIFY row_number() OVER (PARTITION BY instrument_id,day
                ORDER BY (source={literal(CN_ETF_SHARE_VOLUME_SOURCE)}) DESC)=1)""")
    if STOCK_SPLIT in mapped_keys and CN_ETF_SHARE_ACTIONS in release.manifest["stores"]["reference"]["tables"]:
        con.execute("CREATE TEMP VIEW pinned_etf_actions AS " + release.query("reference", CN_ETF_SHARE_ACTIONS))
        con.execute("CREATE TEMP VIEW pinned_etf_action_receipts AS " + release.query("reference", "source_receipts"))
        verify(STOCK_SPLIT, f"""SELECT a.instrument_id,a.action_date,a.new_shares_per_old_share::DOUBLE,a.receipt_id
            FROM pinned_etf_actions a JOIN pinned_etf_action_receipts r USING(receipt_id)
            WHERE a.action_date {scope} AND a.action_type<>'initial_conversion'
            AND a.source={literal(CN_ETF_SHARE_ACTION_SOURCE)} AND r.datasource_tag=a.source
            AND r.provenance_status='raw_checksum_verified' AND a.provenance_status='raw_checksum_verified'
            AND json_extract_string(r.native_parameters,'$.instrument_id')=a.instrument_id
            AND a.instrument_id IN (SELECT instrument_id FROM cn_price_symbols WHERE split_part(instrument_id,':',3)='ETF')""")
    if RETURNS in mapped_keys and has_indicators:
        source = literal(CN_SHARE_VOLUME_SOURCE)
        verify(RETURNS, f"""SELECT d.instrument_id,d.day,d.value,p.receipt_reference
            FROM pinned_cn_indicators d JOIN cn_sample_symbols USING(instrument_id)
            JOIN pinned_cn_prices p ON p.instrument_id=d.instrument_id AND p.day=d.day AND p.source=d.source
                AND p.adjustment='raw' AND p.volume_unit='shares' AND p.volume_native>0
                AND p.receipt_reference=json_extract_string(d.lineage,'$.source_receipt_id')
                AND p.close=json_extract(d.lineage,'$.raw_close_cny')::DOUBLE
            WHERE d.day {scope} AND d.source={source} AND d.method_id={literal(CN_RETURN_METHOD)}
              AND d.field_id={literal(CN_RETURN_FIELD)} AND d.units='fraction'""")
    if "source_receipts" in release.manifest["stores"]["cn"]["tables"]:
        con.execute("CREATE TEMP VIEW pinned_cn_price_receipts AS " + release.query("cn", "source_receipts"))
        con.execute("""UPDATE sample_lineage l SET provenance_status=r.provenance_status
            FROM pinned_cn_price_receipts r, sample_values s
            WHERE s.field_key=l.field_key AND s.symbol=l.symbol AND s.session_date=l.session_date
                AND s.dataset IN (?, 'daily_indicators') AND s.source=r.datasource_tag AND l.source_receipt_id=r.receipt_id
                AND r.provenance_status='raw_checksum_verified'
                AND r.raw_sha256 IS NOT NULL AND r.original_receipt_sha256 IS NOT NULL""", [CN_PRICES])
    etf_price_count = con.execute("""SELECT count(*) FROM sample_values
        WHERE dataset IN (?, 'daily_indicators') AND symbol=ANY(?)""", [CN_PRICES, list(etfs)]).fetchone()[0]
    if etf_price_count and ("source_receipts" not in release.manifest["stores"]["cn"]["tables"] or con.execute("""
        SELECT count(*) FROM sample_values s JOIN sample_lineage l USING(field_key,symbol,session_date)
        JOIN pinned_cn_price_receipts r ON l.source_receipt_id=r.receipt_id AND s.source=r.datasource_tag
        WHERE s.dataset IN (?, 'daily_indicators') AND s.symbol=ANY(?) AND l.provenance_status='raw_checksum_verified'
            AND json_extract_string(r.native_parameters,'$.instrument_id')=s.symbol
            AND (s.source NOT IN (?,?) OR json_extract_string(r.native_parameters,'$.adjustment')='raw')
        """, [CN_PRICES, list(etfs), CN_ETF_PRICE_SOURCE, CN_ETF_SHARE_VOLUME_SOURCE]).fetchone()[0] != etf_price_count):
        raise ValueError("Mainland ETF cash value lacks a verified instrument receipt")
    if RETURNS in mapped_keys and con.execute("""SELECT count(*) FROM sample_values v
            LEFT JOIN sample_lineage l USING(field_key,symbol,session_date)
            WHERE v.field_key=? AND l.provenance_status IS DISTINCT FROM 'raw_checksum_verified'
            """, [RETURNS]).fetchone()[0]:
        raise ValueError("BaoStock return lacks a verified source receipt")
    if symbols and share_source == CN_PRICE_SOURCE:
        verify_sina_aggregates(con, release, adv_method)
    if CASH_DIVIDEND in mapped_keys and CN_ETF_CASH_DISTRIBUTIONS in release.manifest["stores"]["reference"]["tables"]:
        con.execute("CREATE TEMP VIEW pinned_etf_cash AS " + release.query("reference", CN_ETF_CASH_DISTRIBUTIONS))
        con.execute("CREATE TEMP VIEW pinned_etf_cash_receipts AS " + release.query("reference", "source_receipts"))
        verify(CASH_DIVIDEND, f"""SELECT a.instrument_id,a.ex_date,CAST(a.gross_cash_cny_per_10*0.1 AS DOUBLE),a.receipt_id
            FROM pinned_etf_cash a JOIN pinned_etf_cash_receipts r USING(receipt_id)
            WHERE a.ex_date {scope} AND a.source={literal(CN_ETF_CASH_DISTRIBUTION_SOURCE)}
            AND r.datasource_tag=a.source AND r.provenance_status='raw_checksum_verified'
            AND a.provenance_status='raw_checksum_verified'
            AND json_extract_string(r.native_parameters,'$.instrument_id')=a.instrument_id
            AND json_extract_string(r.native_parameters,'$.ex_date')=CAST(a.ex_date AS VARCHAR)
            AND r.raw_sha256 IS NOT NULL AND r.original_receipt_sha256 IS NOT NULL
            AND a.instrument_id IN (SELECT instrument_id FROM cn_price_symbols WHERE split_part(instrument_id,':',3)='ETF')
            """, dataset=CN_ETF_CASH_DISTRIBUTIONS)
    if CASH_DIVIDEND not in mapped_keys or CN_DISTRIBUTIONS not in release.manifest[
            "stores"]["reference"]["tables"]:
        return
    con.execute("CREATE TEMP VIEW pinned_cn_distributions AS " + release.query("reference", CN_DISTRIBUTIONS))
    con.execute("CREATE TEMP VIEW pinned_cn_receipts AS " + release.query("reference", "source_receipts"))
    distribution_sources = ",".join(map(literal, CN_EQUITY_DISTRIBUTION_SOURCES))
    verify(CASH_DIVIDEND, f"""WITH by_source AS (
        SELECT instrument_id,ex_date,d.source,count(*) AS observations,
            min(gross_cash_cny_per_10) AS amount,min(d.receipt_id) AS receipt,
            count_if(r.datasource_tag=d.source) AS receipt_matches
        FROM pinned_cn_distributions d JOIN cn_sample_symbols USING(instrument_id)
        LEFT JOIN pinned_cn_receipts r USING(receipt_id)
        WHERE d.source IN ({distribution_sources}) AND ex_date {scope}
            AND gross_cash_cny_per_10>0
        GROUP BY instrument_id,ex_date,d.source
        )
        SELECT instrument_id,ex_date,CAST(min(amount)*0.1 AS DOUBLE),
            arg_min(receipt,list_position([{distribution_sources}],source))
        FROM by_source GROUP BY instrument_id,ex_date
        HAVING max(observations)=1 AND min(amount)=max(amount) AND min(receipt_matches)=1""",
        dataset=CN_DISTRIBUTIONS)


def verify_sina_aggregates(con, release, adv_method):
    """Check the selected Sina values against the typed bars and venue calendar."""
    missing_receipt = con.execute("""SELECT count(*) FROM sample_values v
        LEFT JOIN sample_lineage l USING(field_key,symbol,session_date)
        WHERE field_key IN (?,?,?) AND v.source=? AND l.provenance_status IS DISTINCT FROM 'raw_checksum_verified'
        """, [VOLUME, ADV20, VWAP, CN_PRICE_SOURCE]).fetchone()[0]
    if missing_receipt:
        raise ValueError("Sina volume or aggregate value lacks a verified source receipt")
    if con.execute("""SELECT count(*) FROM sample_values v LEFT JOIN pinned_cn_prices p
        ON v.symbol=p.instrument_id AND v.session_date=p.day AND v.source=p.source
           AND p.adjustment='raw' AND p.volume_unit='shares' AND p.volume_native>0
        LEFT JOIN sample_lineage l ON l.field_key=v.field_key AND l.symbol=v.symbol
            AND l.session_date=v.session_date
        WHERE v.field_key=? AND v.source=? AND (p.receipt_reference IS DISTINCT FROM l.source_receipt_id
              OR p.turnover_native/p.volume_native IS DISTINCT FROM v.value)
        """, [VWAP, CN_PRICE_SOURCE]).fetchone()[0]:
        raise ValueError("Sina VWAP differs from qualified native aggregates")
    count = con.execute("SELECT count(*) FROM sample_values WHERE field_key=? AND source=?",
                        [ADV20, CN_PRICE_SOURCE]).fetchone()[0]
    if not count:
        return
    con.execute("CREATE TEMP VIEW sina_calendar AS " + release.query("reference", "calendar"))
    con.execute("CREATE TEMP VIEW sina_calendar_receipts AS " + release.query("reference", "source_receipts"))
    matched = con.execute("""SELECT count(*) FROM (
        SELECT v.symbol,v.session_date
        FROM sample_values v
        JOIN sample_lineage l USING(field_key,symbol,session_date)
        JOIN pinned_cn_indicators d ON d.instrument_id=v.symbol AND d.day=v.session_date
            AND d.method_id=? AND d.field_id='trailing_20_session_mean_volume' AND d.source=v.source
        JOIN sina_calendar c ON c.venue=split_part(v.symbol,':',2) AND c.is_open AND c.session='day'
            AND c.day BETWEEN json_extract_string(d.lineage,'$.window_start')::DATE AND v.session_date
        JOIN sina_calendar_receipts r ON r.receipt_id=json_extract_string(d.lineage,'$.calendar_receipt_id')
            AND r.provenance_status='raw_checksum_verified'
        LEFT JOIN pinned_cn_prices b ON b.instrument_id=v.symbol AND b.day=c.day AND b.source=v.source
            AND b.adjustment='raw' AND b.volume_unit='shares' AND b.volume_native>0
        LEFT JOIN pinned_cn_price_receipts p ON p.receipt_id=b.receipt_reference
            AND p.datasource_tag=b.source AND p.provenance_status='raw_checksum_verified'
            AND p.raw_sha256 IS NOT NULL AND p.original_receipt_sha256 IS NOT NULL
        WHERE v.field_key=?
        GROUP BY v.symbol,v.session_date,v.value
        HAVING count(*)=20 AND count(DISTINCT c.day)=20 AND max(c.day)=v.session_date
            AND min(c.day)=min(json_extract_string(d.lineage,'$.window_start')::DATE)
            AND count(b.volume_native)=20 AND count(p.receipt_id)=20 AND avg(b.volume_native)=v.value
            AND last(b.receipt_reference ORDER BY c.day)=min(l.source_receipt_id)
            AND list(b.receipt_reference ORDER BY c.day)=CASE
                WHEN json_exists(any_value(d.lineage),'$.input_receipt_ids')
                THEN try_cast(json_extract(any_value(d.lineage),'$.input_receipt_ids') AS VARCHAR[])
                ELSE list(l.source_receipt_id ORDER BY c.day)
            END
        )""", [adv_method, ADV20]).fetchone()[0]
    if matched != count:
        raise ValueError("Sina mean volume lacks 20 verified source sessions")


def us_vwap_sample(client, symbols, start, end, source=US_VWAP_SOURCE):
    history = client.release.manifest["stores"].get("history", {}).get("tables", {})
    if "daily_indicators" not in history:
        return [], []
    method, prefix, _ = US_VWAP_METHODS[source]
    native_ids = [prefix + symbol for symbol in symbols]
    values, lineage = [], []
    for row in client.read("daily_indicators", symbols=native_ids, start=start, end=end, source=source):
        if row["method_id"] != method or row["field_id"] != "daily_vwap":
            continue
        receipt = json.loads(row["lineage"])["source_receipt_id"]
        value = row["value"]
        if row["units"] != "USD_per_share" or not receipt or value is None or not math.isfinite(value) or value <= 0:
            raise ValueError("Invalid source-reported US VWAP or receipt")
        values.append((VWAP, row["symbol"], row["day"], value, row["units"], source,
                       "daily_indicators", "raw_unadjusted", None, None, method,
                       client.release.id, "source_reported_vwap;brain_equivalence_unverified;availability_unknown"))
        lineage.append((VWAP, row["symbol"], row["day"], receipt, "raw_checksum_verified"))
    return values, lineage


def verify_us_vwap_sample(con, release, symbols, start, end, source=US_VWAP_SOURCE):
    method, prefix, _ = US_VWAP_METHODS[source]
    instruments = [prefix + symbol for symbol in symbols]
    con.execute("CREATE TEMP VIEW pinned_us_daily_indicators AS " + release.query("history", "daily_indicators"))
    con.execute("CREATE TEMP VIEW pinned_us_bar_receipts AS " + release.query("history", "source_receipts"))
    actual = """SELECT symbol,session_date,value,source_receipt_id
                FROM sample_values JOIN sample_lineage USING(field_key,symbol,session_date)
                WHERE field_key='pv:pv1:vwap'"""
    expected = """SELECT i.symbol,i.day,i.value,r.receipt_id
                  FROM pinned_us_daily_indicators i JOIN pinned_us_bar_receipts r
                    ON r.receipt_id=json_extract_string(i.lineage,'$.source_receipt_id')
                    AND r.datasource_tag=i.source AND r.provenance_status='raw_checksum_verified'
                  WHERE i.instrument_id=ANY(?) AND i.day BETWEEN ? AND ?
                    AND i.source=? AND i.method_id=? AND i.field_id='daily_vwap'
                    AND i.units='USD_per_share' AND r.raw_sha256 IS NOT NULL
                    AND r.original_receipt_sha256 IS NOT NULL"""
    for left,right in ((actual,expected),(expected,actual)):
        difference = con.execute(f"SELECT count(*) FROM (({left}) EXCEPT ALL ({right}))",
                                 [instruments,start,end,source,method]).fetchone()[0]
        if difference:
            raise ValueError("US VWAP sample source equality or checksum lineage failed")


def us_capitalization_sample(con, release, symbols, start, end):
    history = release.manifest["stores"].get("history", {}).get("tables", {})
    if not {"capitalization_observations", "source_receipts"} <= history.keys():
        return [], []
    con.execute("CREATE TEMP VIEW pinned_us_capitalization AS " +
                release.query("history", "capitalization_observations"))
    con.execute("CREATE TEMP VIEW pinned_us_cap_receipts AS " + release.query("history", "source_receipts"))
    rows = con.execute("""SELECT cap.symbol,cap.effective_date,min(cap.value),min(r.receipt_id)
        FROM pinned_us_capitalization cap JOIN pinned_us_cap_receipts r
          ON cap.receipt_sha256=r.receipt_id AND cap.source=r.datasource_tag
          AND r.provenance_status='raw_checksum_verified'
        WHERE cap.symbol=ANY(?) AND cap.effective_date BETWEEN ? AND ?
          AND cap.metric='equity_market_cap' AND cap.currency='USD' AND cap.source=?
          AND cap.value>0 AND isfinite(cap.value)
          AND r.raw_sha256 IS NOT NULL AND r.original_receipt_sha256 IS NOT NULL
        GROUP BY cap.symbol,cap.effective_date HAVING min(cap.value)=max(cap.value)
        ORDER BY cap.symbol,cap.effective_date""",[list(symbols),start,end,US_CAPITALIZATION_SOURCE]).fetchall()
    values = [(CAPITALIZATION,symbol,day,amount/1_000_000,"USD_millions",US_CAPITALIZATION_SOURCE,
               "capitalization_observations","source_rounded_equity_market_cap_at_effective_date",
               None,None,US_CAPITALIZATION_METHOD,release.id,
               "source_rounded_headline;brain_equivalence_unverified;availability_unknown")
              for symbol,day,amount,_ in rows]
    lineage = [(CAPITALIZATION,symbol,day,receipt,"raw_checksum_verified") for symbol,day,_,receipt in rows]
    return values,lineage


def us_share_count_sample(con, release, symbols, start, end):
    history = release.manifest["stores"].get("history", {}).get("tables", {})
    if not {"daily_indicators", "source_receipts"} <= history.keys():
        return [], []
    con.execute("CREATE TEMP VIEW pinned_us_share_counts AS " + release.query("history", "daily_indicators"))
    con.execute("CREATE TEMP VIEW pinned_us_share_receipts AS " + release.query("history", "source_receipts"))
    rows = con.execute("""SELECT d.symbol,d.day,d.source,d.method_id,min(d.value),min(r.receipt_id)
        FROM pinned_us_share_counts d JOIN pinned_us_share_receipts r
          ON json_extract_string(d.lineage,'$.source_receipt_id')=r.receipt_id
          AND d.source=r.datasource_tag AND r.provenance_status='raw_checksum_verified'
        WHERE d.symbol=ANY(?) AND d.day BETWEEN ? AND ?
          AND d.instrument_id='US:EQUITY:'||d.symbol
          AND ((d.source=? AND d.method_id=? AND d.field_id='fund_shares_outstanding' AND d.units='shares_millions')
            OR (d.source=? AND d.method_id=? AND d.field_id='listed_class_shares_outstanding'
                AND d.units='shares' AND d.value=floor(d.value))
            OR (d.source=? AND d.method_id=? AND d.field_id='listed_depositary_shares_outstanding'
                AND d.units='shares' AND d.value=floor(d.value)))
          AND d.value>0 AND isfinite(d.value)
          AND r.raw_sha256 IS NOT NULL AND r.original_receipt_sha256 IS NOT NULL
        GROUP BY d.symbol,d.day,d.source,d.method_id HAVING min(d.value)=max(d.value)
        ORDER BY d.symbol,d.day""",[list(symbols),start,end,US_FUND_SHARES_SOURCE,US_FUND_SHARES_METHOD,
                                    US_LISTED_SHARES_SOURCE,US_LISTED_SHARES_METHOD,
                                    US_DEPOSITARY_SHARES_SOURCE,US_DEPOSITARY_SHARES_METHOD]).fetchall()
    values, lineage = [], []
    for symbol,day,source,method,amount,receipt in rows:
        if source == US_FUND_SHARES_SOURCE:
            count = amount
            convention,quality = "fund_shares_at_issuer_reported_date","source_display_precision"
        elif source == US_LISTED_SHARES_SOURCE:
            count = amount/1_000_000
            convention,quality = "listed_class_shares_at_filing_context_date","source_native_filing_context"
        else:
            count = amount/1_000_000
            convention,quality = "listed_depositary_shares_at_filing_reported_date","source_native_filing_text"
        values.append((SHARESOUT,symbol,day,count,"shares_millions",source,"daily_indicators",convention,
                       None,None,method,release.id,quality+";brain_equivalence_unverified;availability_unknown"))
        lineage.append((SHARESOUT,symbol,day,receipt,"raw_checksum_verified"))
    return values,lineage


def us_open_interest_sample(con, release, symbols, start, end, mapped_keys):
    with_ratio = OPTION_OI_RATIO in mapped_keys
    fields = {column: key for key, (column, _) in OPTION_OI_FIELDS.items() if key in mapped_keys or with_ratio}
    history = release.manifest["stores"].get("history", {}).get("tables", {})
    if not fields or not {"daily_indicators", "source_receipts"} <= history.keys():
        return [], []
    con.execute("CREATE TEMP VIEW pinned_oi_indicators AS " + release.query("history", "daily_indicators"))
    con.execute("CREATE TEMP VIEW pinned_oi_receipts AS " + release.query("history", "source_receipts"))
    rows = con.execute("""SELECT symbol,day,field_id,value,lineage FROM pinned_oi_indicators
        WHERE symbol=ANY(?) AND day BETWEEN ? AND ? AND source=? AND method_id=? AND field_id=ANY(?)
          AND market='US' AND venue='OPRA' AND instrument_id=symbol
          AND units='contracts' AND value>=0 AND isfinite(value) AND value=floor(value)""",
        [list(symbols), start, end, OPTION_OI_SOURCE, OPTION_OI_METHOD, list(fields)]).fetchall()
    values, lineage, totals = [], [], {}
    source_tags = {
        "source_receipt_ids": {OPTION_OI_SOURCE, OPTION_OI_ADJUSTED_SOURCE},
        "listing_receipt_ids": {OPTION_OI_LISTING_SOURCE},
    }
    for symbol, day, indicator, amount, metadata in rows:
        details = json.loads(metadata)
        if details.get("listing_scope_as_of") != day.isoformat() or not details.get("listed_contracts"):
            raise ValueError("Missing dated listing scope for open-interest total")
        key = fields[indicator]
        verified = []
        for role, tags in source_tags.items():
            requested = set(details.get(role, []))
            receipts = con.execute("""SELECT receipt_id FROM pinned_oi_receipts
                WHERE datasource_tag=ANY(?) AND receipt_id=ANY(?) AND provenance_status='raw_checksum_verified'
                  AND regexp_full_match(raw_sha256,'[0-9a-f]{64}')
                  AND regexp_full_match(original_receipt_sha256,'[0-9a-f]{64}')""",
                [sorted(tags), sorted(requested)]).fetchall()
            if not requested or {rid for rid, in receipts} != requested:
                raise ValueError("Missing verified receipt for open-interest total")
            verified.extend((role, rid) for rid in sorted(requested))
        if key in mapped_keys:
            values.append((key, symbol, day, amount, "contracts", OPTION_OI_SOURCE, "daily_indicators",
                           "reported_open_interest_at_effective_session_close", None, None, OPTION_OI_METHOD,
                           release.id, "complete_dated_listed_chain;brain_equivalence_unverified;availability_unknown"))
            lineage.extend((key, symbol, day, role, rid) for role, rid in verified)
        if with_ratio:
            totals.setdefault((symbol, day), {})[key] = (amount, verified, details["listed_contracts"])
    for (symbol, day), pair in totals.items():
        call, put = (pair.get(key) for key in OPTION_OI_FIELDS)
        if call is None or put is None or call[0] == 0 or call[1:] != put[1:]:
            continue
        values.append((OPTION_OI_RATIO, symbol, day, put[0] / call[0], "ratio", OPTION_OI_SOURCE,
                       "daily_indicators", "put_contracts_divided_by_call_contracts_at_effective_session_close",
                       None, None, OPTION_OI_RATIO_METHOD, release.id,
                       "complete_dated_listed_chain;brain_equivalence_unverified;availability_unknown"))
        lineage.extend((OPTION_OI_RATIO, symbol, day, role, rid) for role, rid in call[1])
    return values, lineage


def cn_etf_option_volume_windows(symbols, days, native, start, release, *, supplemental=()):
    volumes = {
        (row["underlying"], row["day"]): (
            row["call_vol"] + row["put_vol"], row["source_receipt_id"], row["source"])
        for row in native
        if all(v is not None and math.isfinite(v) and v >= 0 and v == int(v)
               for v in (row["call_vol"], row["put_vol"]))
    }
    for row in supplemental:
        counts = row["call_vol"], row["put_vol"]
        if not all(v is not None and math.isfinite(v) and v >= 0 and v == int(v) for v in counts):
            raise ValueError("Invalid broker ETF option volume counts")
        volumes.setdefault((row["underlying"], row["day"]),
                           (sum(counts), row["source_receipt_id"], row["source"]))
    values, lineage = [], []
    for i in range(19, len(days)):
        anchor = days[i]
        if anchor < start:
            continue
        window = days[i-19:i+1]
        for symbol in symbols:
            inputs = [volumes.get((symbol, day)) for day in window]
            if any(item is None for item in inputs):
                continue
            uses_broker = any(item[2] == CN_ETF_OPTION_VOLUME_BROKER_SOURCE for item in inputs)
            source = CN_ETF_OPTION_VOLUME_MIXED_SOURCE if uses_broker else inputs[-1][2]
            quality = "complete_20_exchange_sessions;brain_equivalence_unverified;availability_unknown"
            if uses_broker:
                quality += ";broker_volume_complement"
            values.append((CN_ETF_OPTION_VOLUME_MEAN, symbol, anchor, sum(item[0] for item in inputs) / 20,
                           "contracts", source, CN_ETF_OPTION_FLOW,
                           "mean_total_volume_over_20_exchange_sessions_including_sample_date", None, None,
                           CN_ETF_OPTION_VOLUME_MEAN_METHOD, release,
                           quality))
            lineage.extend((symbol, anchor, day, item[0], item[1]) for day, item in zip(window, inputs, strict=True))
    return values, lineage


def cn_etf_option_sample(client, symbols, start, end, mapped_keys, *, broker_volume_complement=False):
    """Read exchange totals and optionally fill rolling volume inputs from broker reports."""
    fields = mapped_keys.intersection(CN_ETF_OPTION_FIELDS)
    mean_requested = CN_ETF_OPTION_VOLUME_MEAN in mapped_keys
    rows, values, lineage, volume_lineage = [], [], [], []
    if not fields and not mean_requested:
        return rows, values, lineage, volume_lineage
    for venue, source in CN_ETF_OPTION_SOURCES.items():
        etfs = [symbol for symbol in symbols if symbol.split(":")[1] == venue]
        if not etfs:
            continue
        days = []
        if mean_requested:
            with connect_store(client.home, "reference", release=client.release.id) as reference:
                before = reference.execute("""SELECT DISTINCT day FROM calendar
                    WHERE venue=? AND is_open AND day<? ORDER BY day DESC LIMIT 19""", [venue, start]).fetchall()
                current = reference.execute("""SELECT DISTINCT day FROM calendar
                    WHERE venue=? AND is_open AND day BETWEEN ? AND ? ORDER BY day""",
                    [venue, start, end]).fetchall()
            days = [day for day, in reversed(before)] + [day for day, in current]
        native = client.read_tagged(CN_ETF_OPTION_FLOW, symbols=etfs, start=days[0] if days else start,
                                    end=end, source=source)
        for row in native:
            receipt = row["source_receipt_id"]
            details = json.loads(row["note"])
            if (row["method"] != CN_ETF_OPTION_METHOD
                    or row["provenance_status"] != "explicit_receipt_membership_linked"
                    or not receipt or receipt != details.get("receipt_id")
                    or details.get("native_trading_day") != row["day"].isoformat()):
                raise ValueError("ETF option totals lack dated exchange report provenance")
            symbol, day = row["underlying"], row["day"]
            if day < start:
                continue
            rows.append(row)
            for key in sorted(fields):
                column, units, _ = CN_ETF_OPTION_FIELDS[key]
                value = row[column]
                if value is None:
                    continue
                values.append((key, symbol, day, value, units, source, CN_ETF_OPTION_FLOW,
                               "exchange_reported_etf_option_session_totals", None, None,
                               CN_ETF_OPTION_METHOD, client.release.id,
                               "exchange_reported;brain_equivalence_unverified;availability_unknown"))
                lineage.append((key, symbol, day, receipt, "explicit_receipt_membership_linked"))
        if mean_requested:
            supplemental = []
            if broker_volume_complement and venue == "SZSE" and days:
                supplemental = client.read_tagged(CN_ETF_OPTION_FLOW, symbols=etfs, start=days[0],
                                                  end=end, source=CN_ETF_OPTION_VOLUME_BROKER_SOURCE)
                for row in supplemental:
                    detail = json.loads(row["note"])
                    if (row["method"] != CN_ETF_OPTION_VOLUME_BROKER_METHOD
                            or row["provenance_status"] != "explicit_receipt_membership_linked"
                            or not row["source_receipt_id"] or row["source_receipt_id"] != detail.get("receipt_id")
                            or detail.get("native_trading_day") != row["day"].isoformat()):
                        raise ValueError("Broker ETF option volume lacks dated report provenance")
            means, windows = cn_etf_option_volume_windows(etfs, days, native, start, client.release.id,
                                                           supplemental=supplemental)
            values.extend(means)
            volume_lineage.extend(windows)
    return rows, values, lineage, volume_lineage


def build(catalog, *, home=None, symbols=("SPY",), start="2026-10-01", end="2026-10-16", release=None,
          fresh_catalog=None, with_option_sample=False, market="US", cn_share_source=None, cn_return_method=None,
          us_vwap_source=None, cn_etf_broker_volume_complement=False, cn_etf_futu_prices=False,
          cn_sina_kline_complement=False):
    start, end = date.fromisoformat(start), date.fromisoformat(end)
    symbols = tuple(dict.fromkeys(symbols))
    if start > end or (end - start).days > 31 or not 1 <= len(symbols) <= 10:
        raise ValueError("Sample must use 1–10 symbols and at most 32 calendar dates")
    if market not in ("US", "CN"):
        raise ValueError("Sample market must be US or CN")
    cn_etfs = []
    cn_equities = []
    if market == "CN":
        cn_etfs = [symbol for symbol in symbols if re.fullmatch(r"CN:(SSE|SZSE):ETF:\d{6}", symbol)]
        cn_equities = [symbol for symbol in symbols if re.fullmatch(
            r"CN:(SSE:EQUITY:(60|68)|SZSE:EQUITY:(00|30))\d{4}", symbol)]
        if with_option_sample or len(cn_equities) + len(cn_etfs) != len(symbols):
            raise ValueError("CN sample requires venue-qualified SSE/SZSE A-share equity or ETF IDs")
    if cn_share_source is not None and (market != "CN" or cn_share_source not in CN_VOLUME_METHODS):
        raise ValueError("CN share source must be a supported source for a CN sample")
    if cn_return_method is not None and (market != "CN" or cn_return_method != CN_RETURN_METHOD):
        raise ValueError("CN return method must be the supported exchange-reference method for a CN sample")
    if cn_etf_broker_volume_complement and not any(symbol.startswith("CN:SZSE:ETF:") for symbol in cn_etfs):
        raise ValueError("Broker ETF volume complement requires a Shenzhen ETF sample")
    if cn_etf_futu_prices and not cn_etfs:
        raise ValueError("Futu ETF prices require a mainland ETF sample")
    if cn_sina_kline_complement and not cn_equities:
        raise ValueError("Sina K-line complement requires a mainland equity sample")
    if us_vwap_source is not None and (market != "US" or us_vwap_source not in US_VWAP_METHODS):
        raise ValueError("US VWAP source must be a supported source for a US sample")
    us_vwap_source = us_vwap_source or US_VWAP_SOURCE
    cn_share_source = cn_share_source or CN_SHARE_VOLUME_SOURCE
    catalog, manifest = verify_catalog(catalog)
    fresh_manifest = None
    if fresh_catalog is not None:
        fresh_catalog, fresh_manifest = verify_catalog(fresh_catalog)
    m = MarketData(home=home, backend="parquet", release=release)
    stamp = datetime.now(UTC)
    folder = m.home / "var/maintenance" / (stamp.strftime("brain-inventory-%Y%m%dT%H%M%SZ-") + uuid.uuid4().hex[:8])
    folder.mkdir(parents=True)
    # Retain this folder on failure. Only report.json signifies verified completion.
    con = duckdb.connect(str(folder / "inventory.duckdb"))
    try:
        con.execute("SET TimeZone='UTC'")
        con.execute("BEGIN TRANSACTION")
        con.execute("CREATE TABLE fields AS SELECT * FROM read_parquet(?)", [str(catalog / "fields.parquet")])
        count, keys = con.execute("SELECT count(*),count(DISTINCT field_key) FROM fields").fetchone()
        declared_count = manifest.get("field_keys")
        if declared_count is None:
            declared_count = manifest["counts"]["fields"]
        if count != declared_count or keys != count:
            raise ValueError("Incomplete or duplicate field-key inventory")
        freshness_counts = None
        tables = ["fields", "mapping", "sample_values"]
        if fresh_catalog is not None:
            freshness_counts = extend_fields(con, fresh_catalog, fresh_manifest)
            count = con.execute("SELECT count(*) FROM fields").fetchone()[0]
            tables.extend(["cached_fields", "fresh_fields", "fresh_availability"])
        con.execute("CREATE TABLE mapping (field_key VARCHAR PRIMARY KEY,status VARCHAR,dataset VARCHAR,"
                    "source_column VARCHAR,units VARCHAR,price_convention VARCHAR,method_version VARCHAR,"
                    "dependencies_json JSON,equivalence VARCHAR,next_action VARCHAR)")
        names = [x[0] for x in con.execute("DESCRIBE fields").fetchall()]
        records = []
        for row in con.execute("SELECT * FROM fields ORDER BY field_key").fetchall():
            field = dict(zip(names, row))
            item = classification(field, market=market, cn_share_source=cn_share_source, cn_return_method=cn_return_method,
                                  us_vwap_source=us_vwap_source, cn_etf_options=bool(cn_etfs),
                                  cn_etf_only=bool(cn_etfs) and not cn_equities)
            records.append((field["field_key"], item["status"], item["dataset"], item["column"], item["units"],
                            item["convention"], item["method"], json.dumps(item["dependencies"]),
                            item["equivalence"], item["next_action"]))
        con.executemany("INSERT INTO mapping VALUES (?,?,?,?,?,?,?,?,?,?)", records)
        sample_datasets = [CN_PRICES, CN_DISTRIBUTIONS, "daily_indicators"] if market == "CN" else [
            "us_prices", "daily_indicators", "capitalization_observations"]
        if cn_etfs:
            sample_datasets.extend((CN_ETF_OPTION_FLOW, CN_ETF_SHARE_ACTIONS, CN_ETF_CASH_DISTRIBUTIONS))
        mapped_keys = {r[0] for r in con.execute("SELECT field_key FROM mapping WHERE dataset=ANY(?)",
                                                [sample_datasets]).fetchall()}
        con.execute("CREATE TABLE sample_values (field_key VARCHAR,symbol VARCHAR,session_date DATE,"
                    "value DOUBLE,units VARCHAR,source VARCHAR,dataset VARCHAR,price_convention VARCHAR,"
                    "available_at TIMESTAMPTZ,retrieved_at TIMESTAMPTZ,method_version VARCHAR,"
                    "source_release VARCHAR,quality VARCHAR)")
        # Read source-native observations through the actual immutable SDK dataset.
        if market == "CN":
            rows, values, lineage = [], [], []
            if cn_equities:
                rows, values, lineage = cn_equity_sample(
                    m, cn_equities, start, end, mapped_keys, share_source=cn_share_source,
                    sina_kline_complement=cn_sina_kline_complement)
            if cn_equities and RETURNS in mapped_keys:
                returns, return_lineage = cn_reference_return_sample(m, cn_equities, start, end)
                values.extend(returns)
                lineage.extend(return_lineage)
            etf_prices, etf_values, etf_lineage = cn_etf_cash_sample(
                m, cn_etfs, start, end, mapped_keys, futu_prices=cn_etf_futu_prices)
            rows.extend(etf_prices)
            values.extend(etf_values)
            lineage.extend(etf_lineage)
            etf_aggregates, aggregate_lineage = cn_etf_cash_aggregate_sample(m, cn_etfs, start, end, mapped_keys)
            values.extend(etf_aggregates)
            lineage.extend(aggregate_lineage)
            share_actions, action_lineage = cn_etf_share_action_sample(m, cn_etfs, start, end, mapped_keys)
            values.extend(share_actions)
            lineage.extend(action_lineage)
            etf_distributions, distribution_lineage = cn_etf_cash_distribution_sample(m, cn_etfs, start, end, mapped_keys)
            values.extend(etf_distributions)
            lineage.extend(distribution_lineage)
            options, option_values_cn, option_lineage, option_windows = cn_etf_option_sample(
                m, cn_etfs, start, end, mapped_keys, broker_volume_complement=cn_etf_broker_volume_complement)
            rows.extend(options)
            values.extend(option_values_cn)
            lineage.extend(option_lineage)
            if cn_etfs and CN_ETF_OPTION_VOLUME_MEAN in mapped_keys:
                con.execute("CREATE TABLE cn_etf_option_volume_lineage (symbol VARCHAR,session_date DATE,"
                            "input_session DATE,input_volume DOUBLE,source_receipt_id VARCHAR,"
                            "PRIMARY KEY(symbol,session_date,input_session))")
                if option_windows:
                    con.executemany("INSERT INTO cn_etf_option_volume_lineage VALUES (?,?,?,?,?)", option_windows)
                tables.append("cn_etf_option_volume_lineage")
        else:
            rows = m.read("us_prices", symbols=list(symbols), start=start, end=end)
            values = []
            lineage = []
            columns = {f"pv:pv1:{name}": column for name, column in PV_COLUMNS.items()}
            if with_option_sample:
                columns[OPTION_UNDERLYING_VOLUME] = "volume"
            for row in rows:
                for field_key, column in columns.items():
                    if field_key not in mapped_keys:
                        continue
                    value = row[column]
                    if value is None:
                        continue
                    if not math.isfinite(value) or value < 0 or (column != "volume" and value == 0):
                        raise ValueError("Invalid source-native sample value")
                    values.append((field_key, row["symbol"], row["date"], value,
                                   "shares" if column == "volume" else "source_quote_currency", "yahoo",
                                   "us_prices", "raw_unadjusted", None, None, "source_native_daily_v1",
                                   m.release.id, "source_native;brain_equivalence_unverified;availability_unknown"))
            if ADV20 in mapped_keys:
                values.extend(average_volume_sample(m, symbols, start, end))
            if mapped_keys.intersection(CORPORATE_ACTION_FIELDS):
                values.extend(corporate_action_sample(m, symbols, start, end, mapped_keys))
            if VWAP in mapped_keys:
                vwap_values, lineage = us_vwap_sample(m, symbols, start, end, us_vwap_source)
                values.extend(vwap_values)
            if CAPITALIZATION in mapped_keys:
                cap_values, cap_lineage = us_capitalization_sample(con,m.release,symbols,start,end)
                values.extend(cap_values)
                lineage.extend(cap_lineage)
            if SHARESOUT in mapped_keys:
                share_values, share_lineage = us_share_count_sample(con,m.release,symbols,start,end)
                values.extend(share_values)
                lineage.extend(share_lineage)
            oi_values, oi_lineage = us_open_interest_sample(con, m.release, symbols, start, end, mapped_keys)
            values.extend(oi_values)
            if oi_lineage:
                con.execute("CREATE TABLE option_oi_lineage (field_key VARCHAR,symbol VARCHAR,session_date DATE,"
                            "receipt_role VARCHAR,source_receipt_id VARCHAR,"
                            "PRIMARY KEY(field_key,symbol,session_date,receipt_role,source_receipt_id))")
                con.executemany("INSERT INTO option_oi_lineage VALUES (?,?,?,?,?)", oi_lineage)
                tables.append("option_oi_lineage")
        if market == "CN" or lineage:
            con.execute("CREATE TABLE sample_lineage (field_key VARCHAR,symbol VARCHAR,session_date DATE,"
                        "source_receipt_id VARCHAR,provenance_status VARCHAR,"
                        "PRIMARY KEY(field_key,symbol,session_date))")
            if lineage:
                con.executemany("INSERT INTO sample_lineage VALUES (?,?,?,?,?)", lineage)
            tables.append("sample_lineage")
        if values:
            con.executemany("INSERT INTO sample_values VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)", values)
        # A mapping is observed only when this exact bounded sample contains real values.
        con.execute("UPDATE mapping SET status='observed' WHERE dataset=ANY(?) AND field_key IN "
                    "(SELECT DISTINCT field_key FROM sample_values)", [sample_datasets])
        duplicates = con.execute("SELECT count(*) FROM (SELECT field_key,symbol,session_date FROM sample_values "
                                 "GROUP BY ALL HAVING count(*)>1)").fetchone()[0]
        if duplicates:
            raise ValueError("Duplicate sample keys")
        if market == "CN":
            verify_cn_samples(con, m.release, cn_equities, start, end, mapped_keys,
                              share_source=cn_share_source, etfs=cn_etfs, etf_futu_prices=cn_etf_futu_prices,
                              sina_kline_complement=cn_sina_kline_complement)
        else:
            if any(row[0] == VWAP for row in lineage):
                verify_us_vwap_sample(con, m.release, symbols, start, end, us_vwap_source)
            with connect_store(m.home, "universe", release=m.release.id) as source:
                for row in rows:
                    expected = source.execute("SELECT open,high,low,close,volume FROM prices WHERE symbol=? AND date=?",
                                              [row["symbol"], row["date"]]).fetchall()
                    if len(expected) != 1 or tuple(row[c] for c in PV_COLUMNS) != expected[0]:
                        raise ValueError("Source equality verification failed")
        option_samples = []
        if with_option_sample:
            option_keys = {r[0] for r in con.execute(
                "SELECT field_key FROM mapping WHERE dataset='us_option_bars'").fetchall()}
            if option_keys:
                # Explicitly non-exhaustive: at most 100 source contract-day rows.
                native = m.read("us_option_bars", symbols=list(symbols), start=start, end=end, limit=100)
                option_samples = option_values(native, option_keys, m.release.id)
            con.execute("CREATE TABLE option_sample_values (field_key VARCHAR,contract_id VARCHAR,symbol VARCHAR,"
                        "underlying VARCHAR,expiry DATE,strike DOUBLE,call_put VARCHAR,session_date DATE,"
                        "value DOUBLE,units VARCHAR,source VARCHAR,available_at TIMESTAMPTZ,retrieved_at TIMESTAMPTZ,"
                        "source_release VARCHAR,method_version VARCHAR,quality VARCHAR,"
                        "PRIMARY KEY(field_key,contract_id,session_date))")
            if option_samples:
                con.executemany("INSERT INTO option_sample_values VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)", option_samples)
            if option_samples:
                con.execute("CREATE TEMP VIEW source_option_bars AS " + m.release.query("history", "option_bars"))
                for field, column in OPTION_COLUMNS.items():
                    if con.execute(f"SELECT count(*) FROM option_sample_values s WHERE field_key=? AND NOT EXISTS "
                                   f"(SELECT 1 FROM source_option_bars b WHERE b.source=s.source AND b.symbol=s.symbol "
                                   f"AND b.underlying=s.underlying AND b.expiry=s.expiry AND b.strike=s.strike "
                                   f"AND b.call_put=s.call_put AND b.day=s.session_date AND b.{column}=s.value)",
                                   ["option:option2:" + field]).fetchone()[0]:
                        raise ValueError("Option sample source equality verification failed")
            con.execute("UPDATE mapping SET status='observed' WHERE dataset='us_option_bars' AND field_key IN "
                        "(SELECT DISTINCT field_key FROM option_sample_values)")
            tables.append("option_sample_values")
        for table in tables:
            target = folder / (table + ".parquet")
            con.execute(f"COPY (SELECT * FROM {table} ORDER BY ALL) TO {literal(target)} (FORMAT PARQUET)")
            if con.execute(f"SELECT count(*) FROM read_parquet({literal(target)})").fetchone()[0] != con.execute(
                    f"SELECT count(*) FROM {table}").fetchone()[0]:
                raise ValueError("Parquet row verification failed")
            for left, right in ((table, f"read_parquet({literal(target)})"),
                                (f"read_parquet({literal(target)})", table)):
                if con.execute(f"SELECT count(*) FROM (SELECT * FROM {left} EXCEPT ALL SELECT * FROM {right})").fetchone()[0]:
                    raise ValueError("Parquet value verification failed")
        counts = dict(con.execute("SELECT status,count(*) FROM mapping GROUP BY status").fetchall())
        con.execute("COMMIT")
    finally:
        con.close()
    mainland_scope = []
    if cn_equities:
        mainland_scope.append("Mainland A-share raw OHLC, native share volume, complete 20-session mean volume, "
                              "daily aggregate VWAP and single implemented cash dividends")
    if cn_etfs:
        mainland_scope.append("Mainland ETF cash raw OHLC, share volume, complete 20-session share mean, daily VWAP "
                              "issuer cash distributions and share conversions, exchange-reported option volume, "
                              "open interest and put/call ratios")
    sample_sessions = len(rows)
    if market == "CN":
        sample_sessions = len({(row.get("instrument_id", row.get("underlying")), row["day"]) for row in rows})
    report = {"status": "verified_bounded_sample", "observed_utc": stamp.isoformat(), "source_release": m.release.id,
                  "catalog_manifest_sha256": digest(catalog / "manifest.json"), "catalog_path": str(catalog),
                  "catalog_metadata_retrieved_at": manifest.get("metadata_retrieved_at_utc"),
                  "fresh_catalog_path": str(fresh_catalog) if fresh_catalog else None,
                  "fresh_catalog_manifest_sha256": digest(fresh_catalog / "manifest.json") if fresh_catalog else None,
                  "metadata_freshness_counts": freshness_counts,
                  "field_count": count, "mapping_status_counts": counts, "sample_values": len(values),
                  "option_open_interest_total_sample_values": sum(row[0] in OPTION_OI_FIELDS for row in values),
                  "option_open_interest_ratio_sample_values": sum(row[0] == OPTION_OI_RATIO for row in values),
                  "option_underlying_volume_sample_values": sum(row[0] == OPTION_UNDERLYING_VOLUME for row in values),
                  "option_sample_values": len(option_samples), "option_sample_contract_day_limit": 100,
                  "option_source_partitions": m.release.table("history", "option_bars")["partitions"] if with_option_sample else None,
                  "market": market, "sample_sessions": sample_sessions, "symbols": list(symbols),
                  "start": str(start), "end": str(end),
                  "source_partitions": (m.release.table("cn", "equity_daily" if cn_equities else "option_flow_daily")
                                        if market == "CN" else m.release.table("universe", "prices"))["partitions"],
                  "brain_value_equivalence_verified": False, "historical_available_at_known": False,
                  "limitations": (mainland_scope if market == "CN" else [
                               "US PV primitives, source-reported daily VWAP, native dated equity market capitalization and share counts, trailing volume, dated corporate actions and complete listed-chain open-interest totals; optional underlying share volume and two option contract primitives"
                               ]) + [
                               "Source-qualified option vector records do not establish BRAIN vector universe equivalence",
                               "No constant-tenor IV, quote, HKG or proprietary model values claimed",
                               "Session dates are preserved; historical availability and retrieval time stay null",
                               "Sample copy does not refresh underlying provider data or publish a new lake release"],
                  "sha256": {p.name: digest(p) for p in folder.iterdir() if p.is_file()}}
    if market == "CN":
        if cn_equities:
            report["cn_share_source"] = cn_share_source
            report["cn_return_method"] = cn_return_method
            if cn_sina_kline_complement:
                report["cn_sina_kline_complement_ohlc_values"] = sum(row[5] == CN_PRICE_KLINE_SOURCE for row in values)
            if CN_DISTRIBUTIONS in m.release.manifest["stores"]["reference"]["tables"]:
                report["distribution_source_partitions"] = m.release.table("reference", CN_DISTRIBUTIONS)["partitions"]
        if cn_etfs:
            report["cn_etf_share_action_sample_values"] = len(share_actions)
            report["cn_etf_cash_distribution_sample_values"] = len(etf_distributions)
            report["cn_etf_cash_ohlc_sample_values"] = sum(
                row[6] == CN_PRICES and row[1] in cn_etfs and row[0].rsplit(":", 1)[1] in CN_OHLC_COLUMNS for row in values)
            report["cn_etf_cash_share_volume_sample_values"] = sum(
                row[0] == VOLUME and row[1] in cn_etfs for row in values)
            report["cn_etf_cash_aggregate_sample_values"] = {
                key: sum(row[0] == key and row[1] in cn_etfs for row in values) for key in (ADV20, VWAP)
            }
            report["cn_etf_cash_source_partitions"] = m.release.table("cn", "equity_daily")["partitions"]
            if cn_etf_futu_prices:
                report["cn_etf_cash_ohlc_source"] = CN_ETF_SHARE_VOLUME_SOURCE
            report["cn_etf_option_total_sample_values"] = sum(row[6] == CN_ETF_OPTION_FLOW for row in values)
            report["cn_etf_option_volume_mean_sample_values"] = sum(row[0] == CN_ETF_OPTION_VOLUME_MEAN for row in values)
            if cn_etf_broker_volume_complement:
                report["cn_etf_option_broker_volume_mean_sample_values"] = sum(
                    row[0] == CN_ETF_OPTION_VOLUME_MEAN and row[5] == CN_ETF_OPTION_VOLUME_MIXED_SOURCE
                    for row in values)
            report["cn_etf_option_flow_source_partitions"] = m.release.table("cn", "option_flow_daily")["partitions"]
    if market == "US":
        report["us_vwap_source"] = us_vwap_source
    if market == "US" and any(row[0] == CAPITALIZATION for row in values):
        report["capitalization_source_partitions"] = m.release.table("history", "capitalization_observations")[
            "partitions"]
    temporary = folder / "report.tmp"
    temporary.write_text(json.dumps(report, indent=2) + "\n")
    temporary.replace(folder / "report.json")
    return folder, report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--catalog", required=True)
    parser.add_argument("--market", choices=("US", "CN"), default="US")
    parser.add_argument("--symbols", nargs="+", default=["SPY"])
    parser.add_argument("--cn-share-source", choices=CN_VOLUME_METHODS)
    parser.add_argument("--cn-return-method", choices=(CN_RETURN_METHOD,))
    parser.add_argument("--cn-etf-broker-volume-complement", action="store_true",
                        help="Use receipt-backed broker volume for missing Shenzhen ETF option volume inputs")
    parser.add_argument("--cn-etf-futu-prices", action="store_true",
                        help="Read mainland ETF cash OHLC from raw Futu daily bars")
    parser.add_argument("--cn-sina-kline-complement", action="store_true",
                        help="Fill missing mainland equity OHLC with receipt-backed Sina daily K-lines")
    parser.add_argument("--us-vwap-source", choices=US_VWAP_METHODS)
    parser.add_argument("--start", default="2026-10-01")
    parser.add_argument("--end", default="2026-10-16")
    parser.add_argument("--release")
    parser.add_argument("--fresh-catalog")
    parser.add_argument("--with-option-sample", action="store_true")
    args = parser.parse_args()
    folder, report = build(args.catalog, home=data_home(), symbols=args.symbols,
                           start=args.start, end=args.end, release=args.release, fresh_catalog=args.fresh_catalog,
                           with_option_sample=args.with_option_sample, market=args.market,
                           cn_share_source=args.cn_share_source, cn_return_method=args.cn_return_method,
                           cn_etf_broker_volume_complement=args.cn_etf_broker_volume_complement,
                           cn_etf_futu_prices=args.cn_etf_futu_prices,
                           cn_sina_kline_complement=args.cn_sina_kline_complement,
                           us_vwap_source=args.us_vwap_source)
    print(json.dumps(dict(path=str(folder), **{k: report[k] for k in
                     ("status", "field_count", "mapping_status_counts", "sample_values",
                      "option_underlying_volume_sample_values", "option_open_interest_total_sample_values",
                      "option_open_interest_ratio_sample_values", "option_sample_values", "source_release")})))


if __name__ == "__main__":
    main()
