# BRAIN PV/options delivery

This page preserves dated delivery/method evidence. For current acquisition scope,
see requirements (local `requirements/README.md`); for live status, see
[Operations](OPERATIONS.md). Counts and “current” results below refer to their
recorded run, not a continuously refreshed coverage claim.

The canonical calculation graph now also delivers **32,749 non-NULL US/CN PV
values** (33,729 rows with explicit warmup/missing-input cases) through
`daily_indicators`. Its three documented local methods and per-market historical
scope are in [Daily indicators](DAILY_INDICATORS.md). These calculated fields
are distinct from the primitive mapping/sample inventory below and do not claim
exact BRAIN equivalence or complete market coverage.

## US and mainland China field registry — November 18, 2026

The release-pinned registry has one record for each of the 15,225 keys
in the scoped requirements dictionary. It preserves original descriptions,
types and native regions. Nine audits of release `20261117T231606Z_0b92faaa`
verified 2,005 sample rows across 19 keys and 97 combinations of field,
market, source, method and audit. Counts include overlaps between audits.
The 15,205 metadata-only keys and one ambiguous definition remain open.

`registry.parquet` is the field index. Join `variants.parquet` on
`field_key` for release, local method, source, units, dependency references,
sample symbols, session bounds, availability counts and the exact audit
containing the values and lineage. `decisions.parquet` retains each audit's
mapping decisions, including candidates without sampled values. A local
`derived_exact` designation describes the named calculation and its
verified inputs. BRAIN formula and universe equivalence, historical
availability, and complete per-field dependencies and coverage remain open.

Build with `./scripts/native.sh python scripts/build_brain_field_registry.py`
using the scoped dictionary with `--catalog`, the common `--release`,
one `--audit` per verified audit folder and a new `--output` directory.
The builder verifies catalog and audit checksums, rejects release
mismatches and compares all exported rows in both directions. The report
lists the nine input paths and all output hashes.
[Registry report](/home/vic/data_providers/runtime/var/maintenance/brain-us-cn-field-registry-20261118/report.json)

## Scope correction — November 7, 2026

Any older wording below describing HKG features as pending is historical only.
HK/HKG and other non-US/non-mainland-CN listings are excluded from acquisition,
not future delivery gaps. Primitive mappings and samples do not establish current
market coverage or proprietary BRAIN formula equivalence. No stored evidence or
historical receipt was changed in this correction.

## Current union and actual option sample — 2026-10-18

The authenticated supplement extends the mapping inventory to **20,287 keys**:
11,794 cached keys confirmed in refreshed scopes, 106 new keys and 8,387 cached
keys retained with unconfirmed freshness. Cached and fresh description sets
remain separate, with a combined distinct set used for conservative mapping.
591 description-set differences are scoped comparison evidence, not proof of
changed formulas. `fresh_availability.parquet` preserves each fresh definition's
region/universe/delay, retrieval time, raw JSON and relative source receipt path;
`cached_fields.parquet` retains original cached scope summaries and unknown
retrieval freshness. Both input bundle manifests are hashed in the run report.

Latest verified run:
`runtime/var/maintenance/brain-inventory-20261018T014957Z-4b6891bf/`.
It contains **60 PV observations plus 200 option field values** from 100 actual
source contract-day rows. The two additional mapped fields are
`option:option2:option_contract_strike_price` and
`option:option2:option_contract_trading_volume`. They are long-form VECTOR
records keyed by field/source-qualified contract/session, retaining vendor
symbol, underlying, expiry, strike and put/call. Values are verified against
the pinned source's exact contract identity and session. No arrays are aligned
by position or aggregated into a fabricated underlying indicator.

The seven observed mappings describe source-native primitives; BRAIN value and
universe equivalence remain unverified. Current counts are seven `observed`,
20,279 `metadata_only` and one `ambiguous_definition`. Option adjustment and
historical availability remain unknown. A strike observation is contract
metadata observed alongside a bar, not another execution. The contract-day
sample is deliberately capped at 100 and does not assert complete daily chains.

```bash
./scripts/native.sh python -m data_providers.jobs.audit.brain_inventory \
  --catalog docs/requirements/brain_pv_options_20261018/catalog \
  --fresh-catalog docs/requirements/brain_pv_options_20261018/fresh \
  --with-option-sample --symbols SPY --start 2026-10-01 --end 2026-10-16 \
  --release 20261018T010604Z_e4064ee0
```

The optional `option_sample_values` DuckDB table and Parquet file expose
`field_key`, `contract_id`, `symbol`, `underlying`, `expiry`, `strike`,
`call_put`, `session_date`, `value`, `units`, `source`, `available_at`,
`retrieved_at`, `source_release`, `method_version` and `quality`.
The native MarketData input remains `us_option_bars`:

```python
m.read("us_option_bars", symbols=["SPY"], start="2026-10-01", end="2026-10-16", limit=100)
```

Quote prices are not substituted with bar closes. Constant-tenor IV, HKG
intraday features and proprietary outputs remain explicitly pending. Existing
download workers are preserved, and no broad ingestion or database backup copy
is performed by this audit.

## Initial cached-catalog PV sample

The requirement is preserved in
the complete handoff (local `requirements/BRAIN_PV_OPTIONS_20261018.md`). Its 20,181 field
keys describe desired data; metadata is not historical value coverage.

The provider audit `data_providers.jobs.audit.brain_inventory` verifies all catalog
manifest checksums, preserves every field's descriptions/type variants/scopes, and
produces one mapping row per exact category/dataset/field key. Unknown dependencies,
units and methods remain unknown rather than inferred from identifiers.

The first bounded audit used release `20261018T010604Z_e4064ee0`, SPY, and
2026-10-01 through 2026-10-16. It produced **60 actual observations across 12
sessions and five source-native daily PV fields**: raw open/high/low/close and
volume. Five mappings are `observed`, 20,175 remain `metadata_only`, and one is
`ambiguous_definition` (`opt6_30div`: saved description says 20 days).
`observed` means a local provider value exists; BRAIN equivalence is explicitly
unverified. Neither this sample nor this inventory establishes all-market coverage.

The audit is reproducible on the host through the native environment:

```bash
./scripts/native.sh python -m data_providers.jobs.audit.brain_inventory \
  --catalog docs/requirements/brain_pv_options_20261018/catalog \
  --symbols SPY --start 2026-10-01 --end 2026-10-16 \
  --release 20261018T010604Z_e4064ee0
```

Each new `runtime/var/maintenance/brain-inventory-*/` folder contains
`inventory.duckdb`, `fields.parquet`, `mapping.parquet`, `sample_values.parquet`
and `report.json`. Only the final report signals verified completion; unfinished
folders are retained. The report includes catalog hashes, source release and
partition receipts, sample bounds, status counts and output checksums. Exact
values are compared against the pinned source and both directions of each
DuckDB/Parquet export are checked. This audit reads existing observations and
does not download or alter market data or replace the lake's current release.

Select `--market CN` to sample Shanghai and Shenzhen A-share equities with
venue-qualified IDs. The inventory reads raw Sina OHLC, raw BaoStock share
volume, BaoStock mean share volume over 20 consecutive exchange sessions,
published BaoStock daily aggregate VWAP, and implemented cash dividends
from Eastmoney Choice and Shanghai and Shenzhen issuer filings on their
ex-dates. The VWAP method divides daily traded
notional in CNY by traded shares. Its source receipt and both inputs are
recorded in the published indicator lineage. The dividend method divides
gross cash by ten to express the payment in CNY per share. The sample uses
the issuer receipt when both sources report the same single payment.
Dates with multiple reports from one source or disagreeing amounts stay absent.
`sample_lineage.parquet` preserves each sample's receipt reference and
provenance status. The published mean-volume row carries the receipt IDs
for all 20 sessions.

With `--cn-share-source sina_cn_stock_daily`, the audit checks the ordered
receipts for refreshed history windows against all 20 published daily inputs.
Earlier windows with one receipt use that receipt for every input.

For a mainland ETF sample, `--cn-etf-futu-prices` explicitly selects raw
Futu OHLC for every requested ETF. Each value keeps its instrument receipt.
The default ETF OHLC selection remains Sina for 510050 and Eastmoney for
the other ETFs.

For a mainland equity sample, `--cn-sina-kline-complement` fills missing
raw OHLC dates with checksum-backed `sina_cn_stock_daily_kline_api` rows.
Each value retains its endpoint-specific source tag and receipt. The archive
source takes precedence by instrument and session. Share volume, its 20-session
mean, and VWAP follow the configured share source.

```bash
./scripts/native.sh python -m data_providers.jobs.audit.brain_inventory \
  --catalog docs/requirements/brain_pv_options_20261018/us_cn_20261019 \
  --market CN --symbols CN:SSE:EQUITY:600017 CN:SZSE:EQUITY:000099 \
  --start 2026-10-19 --end 2026-11-13 --release 20261115T101628Z_067e92bb
```

For a mainland sample, `--cn-share-source sina_cn_stock_daily` selects
Sina for raw share volume, inclusive 20-session mean volume and daily aggregate
VWAP. Use a release that contains the qualified share units and both Sina
indicator methods. The audit independently recomputes daily VWAP from the
reported notional and shares, and checks all 20 open venue sessions and their
common raw receipt for each sampled mean. The default source for these three
fields is BaoStock.

For mainland daily returns, pass
`--cn-return-method baostock_exchange_reference_close_simple_return_v1`.
The sample reports `raw close / exchange reference close − 1` as a fraction,
with the matching daily bar and checksum-backed BaoStock receipt. The catalog
description leaves the proprietary BRAIN convention open. A published sample
verified 41 values, including Yunnan Baiyao on its September 24 special-dividend
ex-date. [Return sample and raw receipt checks](/home/vic/data_providers/runtime/var/maintenance/cn-published-reference-close-returns-20261115/brain-return-sample-proof.json)

For mainland listed ETF options, supply venue-qualified ETF IDs such as
`CN:SSE:ETF:510050` and `CN:SZSE:ETF:159915` with `--market CN`.
The inventory also returns the raw cash-market open, high, low and close for
the requested ETFs. It uses Sina for `510050` and Eastmoney for the other
listed ETF option underlyings. Each cash bar links to its raw receipt.
The `volume` and `opt6_stkvolu` fields use verified Futu share counts when
the pinned release contains them. The inventory keeps the Sina and Eastmoney
cash price sources and preserves their native volume records separately.
The ETF `split` field reports issuer-confirmed new units per old unit on the
issuer's conversion date. Use `cn_etf_share_actions` to inspect record,
ex and trading dates separately.
ETF `dividend` values are gross CNY per fund unit on the issuer's ex-date.
The value carries the issuer's share basis when a split and distribution
share an ex-date.
For ETF cash aggregates, `adv20` uses the current session and 19 preceding
open venue sessions with verified Futu share counts. The indicator lineage
records every input date, count and receipt. `vwap` divides Futu's reported
daily CNY turnover by that day's share count and requires positive turnover.
When a pinned release contains a verified Sina VWAP for a date without Futu
turnover, the inventory returns that value with its Sina receipt and method.
The audit maps `opt6_cvolu`, `opt6_pvolu`, `opt6_ioc`, `opt6_poi`,
`pcr_vol_all` and `pcr_oi_all` to the exchange-reported daily totals and
ratios in `cn_option_flow`. The sample preserves the exact report receipt
for each value. The two volume counts and the two open-interest counts are
in contracts. Ratios are fractions. `opt6_optvolu20davg` is the mean of
total call and put volume over 20 open venue sessions, including the sample
date. Each input session must have both counts. The
`cn_etf_option_volume_lineage.parquet` output records the volume and source
receipt for all 20 sessions. Historical publication time and BRAIN value
equivalence remain unverified.

For Shenzhen ETF samples, pass `--cn-etf-broker-volume-complement` to
use receipt-backed Founder CIFCO Futures/Wind counts when exchange volume
inputs are missing. Averages that use those inputs carry the source
`szse_exchange_and_founder_cifco_wind_option_volume` and retain each
input's receipt. The switch applies only to `opt6_optvolu20davg`.
The release-pinned 159919 sample recovered 21 averages and matched
all 420 input rows against the separately verified export.
[CLI readback](/home/vic/data_providers/runtime/var/maintenance/szse-159919-aug2021-historical-broker-20261116/brain-cli-broker-volume-readback.json)

The US sample defaults to the raw Alpaca SIP `vw` field. Pass
`--us-vwap-source massive_grouped_raw` to select Massive's native grouped daily
VWAP. The inventory preserves the selected vendor's USD-per-share values and
receipt IDs and leaves dates without usable values empty. The published Massive
readback matched 36 values for AAPL and SPY over 18 October sessions.
[Alpaca historical bars](https://docs.alpaca.markets/us/reference/stockbars)
[Massive release readback](/home/vic/data_providers/runtime/var/maintenance/us-massive-native-vwap-20261115/brain-massive-live-readback.json)

The US market-cap field reads Stock Analysis's rounded company headline in
millions of USD on the provider's explicit valuation date. The audit requires
a checksum-backed source receipt. Fund assets, other currencies, and undated
values stay outside this field. [Verified coverage](/home/vic/data_providers/runtime/var/maintenance/brain-us-dated-native-capitalization-20261115/coverage-proof.json)

The US `pv:pv1:sharesout` mapping reads receipt-backed State Street fund
observations and SEC primary-filing counts for the exact listed equity class
or US depositary shares. It reports millions of shares on the native observation date without
carrying the last value forward. SPY's sponsor reported 1,066.18 million shares
on November 12. APH's filing reported 2,469.261188 million shares on October 27.
BP reported 697.484895 million NYSE depositary shares on February 13, 2026.
Issuer-level SEC observations retain the issuer's CIK in their own series.
[Fund share-count stage](/home/vic/data_providers/runtime/var/maintenance/us-sec-shares-outstanding-20261115/stage-proof.json)
[SEC primary-filing stage](/home/vic/data_providers/runtime/var/maintenance/us-sec-shares-outstanding-20261115/primary-filings/stage-proof.json)
[BP depositary-share stage](/home/vic/data_providers/runtime/var/maintenance/us-sec-shares-outstanding-20261115/primary-filings/bp-nyse-depositary-shares/stage-proof.json)

The US option6 fields `opt6_ioc` and `opt6_poi` report call and put open
interest in contracts. The method requires one explicit ThetaData observation
for every contract in the same-day Massive listing roster, including adjusted
roots in that roster. Option open interest is dated to the close it measures.
The native message time stays in the indicator lineage and historical vendor
availability remains null. The audit exports both receipt sets in
`option_oi_lineage.parquet`. For `option9:pcr_oi_all`, it divides the put
total by the call total when both sides share that roster and the call total
is positive. The October 22 sample in release `20261115T151540Z_ff1137c1`
contains eight totals and four ratios for EWZ, META, SWKS and TLT. It covers
13,606 listed contracts, including 640 adjusted SWKS1 contracts. BRAIN
equivalence remains unverified.
[Published open-interest delivery](/home/vic/data_providers/runtime/var/maintenance/brain-dated-oi-roster-20261115/delivery/verified-delivery.json)
[BRAIN values and receipt readback](/home/vic/data_providers/runtime/var/maintenance/brain-dated-oi-roster-20261115/delivery/brain-inventory-proof.json)

Actual consumer read API:

```python
from data_providers import MarketData

m = MarketData(backend="parquet", release="20261018T010604Z_e4064ee0")
values = m.read("us_prices", symbols=["SPY"], start="2026-10-01", end="2026-10-16",
                columns=["symbol", "date", "open", "high", "low", "close", "volume"])
coverage = m.status("us_prices")
```

For the audit artifacts, substitute the exact run folder printed by the command:

```sql
SELECT f.field_key, f.descriptions_json, m.status, m.equivalence, m.next_action
FROM read_parquet('/absolute/run/fields.parquet') f
JOIN read_parquet('/absolute/run/mapping.parquet') m USING (field_key);

SELECT field_key, symbol, session_date, value, source, price_convention,
       method_version, available_at, source_release, quality
FROM read_parquet('/absolute/run/sample_values.parquet')
ORDER BY field_key, symbol, session_date;
```

The sample preserves source dates and unadjusted columns. Historical availability
and original retrieval timestamps remain NULL; an audit timestamp is neither.
Price units remain source quote currency, without inventing currency metadata.
The report pins the original lake partitions and their checksums; source vendor
raw-response provenance is not newly established by copying an existing release.

Remaining work includes historical option-vector alignment, actual quote access,
30/45/90-day IV methods and inputs, HKG intraday observations and session rules,
and proprietary definitions. The option1 stock-close VECTOR is not mapped to a
scalar option premium. Generic IBKR IV is not assigned to constant-tenor call IV.
OHLC averages are not substituted for VWAP, and ambiguous returns are not computed
before resolving adjustment/total-return conventions. No option, HKG or model
output values are claimed by this initial PV sample.

Requirement monitoring is active in the current provider chat every 30 minutes.
It inspects dte_21_screener, qc_work and brain_work requirements and chat progress,
preserves active maintenance workers, and reports meaningful changes only.
The initial requirement-file hash receipt is
`.local/consumer-requirements-observed.json`; durable run status is kept under
`runtime/var/maintenance/consumer-monitor/`.
