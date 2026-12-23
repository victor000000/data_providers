# Logical dataset reference

Reviewed against [catalog.py](../data_providers/catalog.py) on 2026-11-07. These
are logical SDK/CLI names, not promises of populated or complete source coverage.
For exact fields/types use `schema`; for declared keys and physical partitions
inspect the pinned release manifest or the owning schema module.

```bash
./scripts/native.sh data-providers datasets
./scripts/native.sh data-providers --private datasets
./scripts/native.sh data-providers schema us_option_quotes
./scripts/native.sh data-providers status us_option_quotes
```

## Physical stores

All paths below are relative to the effective runtime, normally
`/home/vic/data_providers/runtime`.

| Store alias | Ingestion file | Main role |
| --- | --- | --- |
| `history` | `market_history.duckdb` | US daily/minute/options/futures, research facts, provenance and indicators |
| `universe` | `market_data/yahoo.duckdb` | US price warehouse, symbols and index membership |
| `cn` | `cn_market.duckdb` | Venue-qualified CN data and product inventory |
| `reference` | `reference.duckdb` | Instruments and option contract reference |
| `trades` | `trades.duckdb` | Private fills, accounts, raw export rows and broker snapshots |

The catalog exposes selected tables. Publication also captures store tables/views
that do not have a logical SDK name. A catalog entry alone does not initialize a
table; reads fail visibly if the selected store/release lacks it.

`us_underlying_native_interval_bars` carries provider-reported 15-minute and
30-minute equity bars. The Alpaca SIP sources use `alpaca_sip_raw_15m` and
`alpaca_sip_raw_30m`. They preserve the reported VWAP and source receipt.
Unrounded traded notional and historical availability are null for this feed.

## Catalog mapping

`Symbol field` is the field targeted by SDK `symbols` or CLI `--symbol`. It is
not universally a stock ticker. `Time field` controls start/end and status bounds;
`—` means the generic filter is unsupported. `Private` requires `private=True`
or CLI `--private` and a backend/release containing the table.

### History store

| Dataset | Physical table | Time field | Symbol field | Private |
| --- | --- | --- | --- | --- |
| `us_reference_rates` | `reference_rate_observations` | `effective_date` | `rate_id` | no |
| `venue_calendar_observations` | `venue_calendar_observations` | `day` | `venue` | no |
| `us_earnings_disclosures` | `us_earnings_disclosures` | `event_day` | `underlying` | no |
| `reference_source_receipts` | `source_receipts` | `received_at` | `datasource_tag` | no |
| `us_dividend_observations` | `dividend_observations` | `ex_dividend_date` | `symbol` | no |
| `us_split_observations` | `split_observations` | `effective_date` | `symbol` | no |
| `iv_observations_v2` | `iv_observations_v2` | `day` | `instrument_id` | no |
| `data_source_registry` | `data_source_registry` | — | `datasource_tag` | no |
| `source_receipts` | `source_receipts` | `received_at` | `datasource_tag` | no |
| `us_index_option_settlements` | `index_option_settlements` | `expiry` | `underlying` | no |
| `fx_observations` | `fx_observations` | `vendor_session_date` | `base_currency` | no |
| `us_option_reference_bars` | `option_reference_bars` | `interval_start` | `underlying` | no |
| `us_theta_option_trade_bars_5m` | `theta_option_trade_bars_5m` | `interval_start` | `underlying` | no |
| `us_option_trade_bars_5m` | `option_trade_bars_5m` | `interval_start` | `underlying` | no |
| `capitalization_observations` | `capitalization_observations` | `retrieved_at` | `symbol` | no |
| `option_listing_observations` | `option_listing_observations` | `retrieved_at` | `underlying` | no |
| `daily_indicators` | `daily_indicators` | `day` | `instrument_id` | no |
| `us_futures_iv` | `us_futures_iv` | `day` | `root` | no |
| `us_futures_option_coverage` | `us_futures_option_coverage` | `day` | `root` | no |
| `us_underlying_research_daily` | `underlying_research_daily` | `session_date` | `symbol` | no |
| `us_option_intraday_greeks` | `option_intraday_greeks` | `interval_ts` | `underlying` | no |
| `us_option_quotes` | `option_nbbo` | `interval_ts` | `underlying` | no |
| `us_option_contract_history` | `option_contract_history` | `session_date` | `underlying` | no |
| `us_option_research_observations` | `option_research_observations` | `session_date` | `underlying` | no |
| `us_underlying_research_bars` | `underlying_research_bars` | `interval_end` | `symbol` | no |
| `us_underlying_bars_5m` | `underlying_bars_5m` | `interval_end` | `symbol` | no |
| `us_underlying_bars_15m` | `underlying_bars_15m` | `interval_end` | `symbol` | no |
| `us_underlying_bars_30m` | `underlying_bars_30m` | `interval_end` | `symbol` | no |
| `us_underlying_native_interval_bars` | `underlying_native_interval_bars` | `interval_end` | `symbol` | no |
| `research_coverage` | `research_coverage` | `session_date` | `symbol` | no |
| `us_futures_products` | `us_futures_products` | `day` | `product_code` | no |
| `us_futures_option_settlements` | `us_futures_option_settlements` | `day` | `root` | no |
| `us_cfe_ux_daily_settlement_reports` | `cfe_ux_daily_settlement_reports` | `day` | `product` | no |
| `us_futures_contracts` | `us_futures_contracts` | `captured_utc` | `root` | no |
| `us_futures_daily` | `us_futures_daily` | `day` | `root` | no |
| `us_futures_option_chains` | `us_futures_option_chains` | `day` | `root` | no |
| `us_futures_option_daily` | `us_futures_option_daily` | `day` | `root` | no |
| `futures_ingestion_checks` | `futures_ingestion_checks` | `checked_utc` | `product` | no |
| `us_daily` | `underlying_daily` | `day` | `symbol` | no |
| `us_minutes` | `underlying_minutes` | `ts_utc` | `symbol` | no |
| `us_option_bars` | `option_bars` | `day` | `underlying` | no |
| `us_option_minutes` | `option_minutes` | `ts_utc` | `underlying` | no |
| `us_iv` | `iv_history` | `day` | `underlying` | no |
| `us_option_greeks` | `option_greeks_daily` | `day` | `underlying` | no |
| `us_option_oi` | `option_oi_daily` | `day` | `underlying` | no |
| `us_option_flow` | `option_flow_daily` | `day` | `underlying` | no |
| `fundamentals` | `fundamentals_snapshot` | `day` | `symbol` | no |

CFE UX daily reports retain the exchange display symbol and expiration. A
nonnumeric price such as `CAB` is stored as a native code. The underlying is
linked only where the dated CFE futures report identifies the monthly VX
contract. Historical availability remains nullable. Archive option identities,
trade volume, open interest and IV are outside this dataset.

### Universe store

| Dataset | Physical table | Time field | Symbol field | Private |
| --- | --- | --- | --- | --- |
| `us_prices` | `prices` | `date` | `symbol` | no |
| `us_symbols` | `symbols` | — | `symbol` | no |
| `index_membership` | `index_membership` | — | `symbol` | no |

### Cn store

| Dataset | Physical table | Time field | Symbol field | Private |
| --- | --- | --- | --- | --- |
| `cn_reference_rates` | `reference_rate_observations` | `effective_date` | `rate_id` | no |
| `cn_option_contract_snapshots` | `option_contract_snapshots` | `report_date` | `underlying` | no |
| `cn_optionable_underlyings` | `optionable_underlying_inventory` | — | `canonical` | no |
| `cn_equity_daily` | `equity_daily` | `day` | `instrument_id` | no |
| `cn_option_history_checks` | `option_history_checks` | `checked_utc` | `product` | no |
| `cn_option_quotes` | `option_quotes` | `ts_utc` | `product` | no |
| `cn_daily` | `futures_daily` | `day` | `product` | no |
| `cn_futures_daily_observations` | `futures_daily_observations` | `day` | `product` | no |
| `cn_futures_trade_bars_5m` | `futures_trade_bars_5m` | `bar_label_utc` | `product` | no |
| `cn_futures_prior_settlements` | `futures_prior_settlements` | `day` | `product` | no |
| `cn_futures_session_settlements` | `futures_session_settlements` | `day` | `product` | no |
| `cn_option_bars` | `option_bars` | `day` | `product` | no |
| `cn_option_risk_daily` | `option_risk_daily` | `day` | `underlying` | no |
| `cn_option_flow` | `option_flow_daily` | `day` | `underlying` | no |
| `cn_option_prior_settlements` | `option_prior_settlements` | `day` | `product` | no |
| `cn_option_session_settlements` | `option_session_settlements` | `day` | `product` | no |
| `cn_option_bar_expiry_evidence` | `option_bar_expiry_evidence` | `day` | `product` | no |
| `cn_iv` | `iv_history` | `day` | `underlying` | no |

`cn_reference_rates` exposes the Ministry of Finance China Government Bond
Yield Curve under `chinabond_mof_cgb_yield_v1`. Rate IDs run from `CGB_3M`
through `CGB_30Y`. Values are annual percentage yields as printed in the
archive. The source normally updates around 17:30 China time. Historical
source event and availability timestamps remain null because the workbook
records dates. Use an earlier fixing for an earlier intraday cutoff.
[Ministry of Finance curve methodology](https://yield.chinabond.com.cn/cbweb-czb-web/czb/bzcxsmDown?locale=en_US)
| `cn_products` | `cn_product_map` | — | `canonical` | no |

In `cn_equity_daily`, `sina_cn_stock_daily_kline_api` identifies raw
OHLC and share volume from Sina's daily JSONP K-line endpoint. Those rows
carry endpoint-specific receipts and null traded notional and historical
availability. The Sina archive is available under `sina_cn_stock_daily`.

`cn_futures_trade_bars_5m` exposes source-labelled five-minute futures
bars. Filter by `venue` and `source`, product in `symbols`, or actual
contract codes in `contract_ids`. Time filters use the UTC bar label.
Each row also has the native local label and a trading day assigned using
the recorded source calendar convention. The archived dataset preserves
zero-volume rows and marks them in `quality`. Native volume, money and
open interest retain the source's units and side convention, which
remain unverified. The historical publication timestamp is unset.

For Dalian futures, `shinny_dce_five_minute_from_native_minutes` identifies
five-minute aggregates from native one-minute sessions. The UTC
and local labels mark the end of each five-minute interval. Volume is in
single-sided lots, open interest comes from the last minute, and native
money and historical availability are null. The CN store’s `source_receipts`
table records the original CSV checksums and request details.

`shinny_mainland_five_minute_from_native_minutes` uses the same interval-end
labels for CFFEX, CZCE, GFEX, INE and SHFE. Each receipt links the original
minute CSV to the exchange's daily report for the same contract and date.
For SHFE and INE sessions that extend past midnight, the local label
follows the civil clock through midnight and `day` follows the exchange
trading date. A Saturday morning bar from a Friday night session can
therefore belong to Monday's trading date.

The quality `volume_reconciled_partial_native_minute_coverage` identifies
trade bars whose original minute file omits some scheduled timestamps.
Receipt-backed daily OHLC, lot count and closing open interest corroborate
the observed trades. The release retains observed positive-volume buckets
and zero-volume buckets with all five timestamps. Each bucket’s open
interest is available when the original file includes its ending minute.

`cn_futures_daily_observations` stores native futures OHLC, settlement, volume
and open interest with a source in the primary key. Filter by `source` and
`venue`, using product codes such as `IF` in `symbols` or native contract
codes such as `IF2612` in `contract_ids`. Each row carries
an explicit `receipt_id`, `provenance_status` and nullable `available_at`.
The retained CFFEX importer validates original CSV or XML reports and their
receipt checksums before writing observations. Use
`python -m data_providers.jobs.history.recover_cffex_futures_observations`
through `scripts/native.sh` to preview the retained scope. Add
`--execute --publish` to merge and publish it. `--output` selects a
resumable staging directory. A dataset read uses existing stores.

For Dalian futures, `shinny_open_history_dce_daily` records the daily OHLC,
volume and closing open interest corroborated by the original five-minute
archive. `shinny_open_history_dce_daily_partial_fields` carries the fields
on which the two sources agree, with disputed fields null. Both sources
leave settlement and historical availability null. Their receipts identify
the original daily CSV and the archive receipt used for each date.

CFFEX reported futures turnover and qualified daily VWAP use
`daily_indicators`, with source `cffex_official_daily` and stable instrument
IDs such as `CN:CFFEX:FUT:TF1506`.

| Method | Field | Convention |
| --- | --- | --- |
| Reported notional (`cffex_reported_futures_notional_v1`) | `traded_notional` | Native reported amount converted from CNY 10,000 to CNY; includes reported zero amounts |
| Qualified VWAP (`cffex_futures_turnover_vwap_v1`) | `daily_vwap` | Reported CNY amount divided by reported lots and the contract multiplier; native index points or CNY per CNY 100 bond face value |

A VWAP requires positive reported lots, usable native OHLC, the applicable
dated price tick, and a total amount compatible with the reported trade
prices and lot count. The historical TF and TS tick changes apply from the
first trading session after their stated settlement-time transitions.
A reported amount remains source data when those checks withhold VWAP.
Lineage records the original report, unit conversion, multiplier, dated tick
rule evidence and pinned input release. Historical availability is unknown.
Detailed coverage and exact held keys are in the
requirements status (local `requirements/PROVIDER_GAP_STATUS_20261114.md`).

CFFEX option turnover uses source `cffex_official_index_option_daily` and
instrument IDs such as `CN:CFFEX:OPT:IO2501-C-3700` in `daily_indicators`.
`cffex_reported_option_notional_v1/traded_notional` preserves the printed
amount in CNY. For options, this is premium turnover.
`cffex_option_turnover_vwap_v1/daily_vwap` is a conditional
report metric: reported amount divided by reported contract units and the
CNY 100 multiplier, admitted only when the printed price range, open/close
endpoints, integer quantity and 0.2-point tick are jointly compatible.
Undefined results retain a typed NULL and `undefined_vwap` quality reason.

The exchange rules include bilateral position netting in reported option
volume. The retained daily reports do not separate that quantity or its
amount. These derived values carry `reported_volume_population_unverified`
and `execution_only_vwap_unverified` in quality and the same limit in
lineage. The `cn_option_bars.vwap` field uses this conditional report model;
its companion indicator provides the method, quality and calculation lineage.
Original receipt links authenticate source prices and counters. The calculation
lineage describes derived values. Execution-only trade VWAP still needs
separate quantity/amount evidence or actual trade records. The existing
settlement-IV positive-volume condition also uses reported volume rather
than a verified execution-only liquidity measure.
[Exchange option rules, Article 19](https://www.cffex.com.cn/u/cms/www/202207/1820311129r5.pdf)

The prior-settlement dataset stores the exchange value for `day` as reported
on the later `report_day`. The price receipt and contract-membership receipt
are separate. Historical availability is nullable. Trade OHLC and volume are
outside this dataset.

The session-settlement dataset records the exchange's same-session settlement
field with its dated report receipt. Join it to `cn_daily` on `venue`,
`product`, `contract`, and `day` to read the exchange value alongside the
original bars. Historical availability remains nullable.

The option prior-settlement dataset uses the later exchange report's native
previous-settlement field and links the contract terms receipt. It records the
earlier exchange session separately from the report date. Historical
availability is nullable. An exact match between two adjacent reports can
establish the settlement even when the contract's expiry is unknown.

`cn_option_session_settlements` records same-session exchange settlement
prices with receipt references for the price report and contract roster.
The SHFE and INE source `shfe_official_option_settlement_parameters`
records the native `SETTLEMENTPRICE` in exchange price units. The SHFE and
INE daily option reports also supply `SETTLEMENTPRICE` under
`shfe_official_daily` or `shfe_official_daily_partial_report`.
`cffex_official_index_option_daily`, `czce_official/annual_option_history`,
and `czce_official_daily` preserve the printed `今结算` as a separate
daily settlement observation. The GFEX
sources `gfex_official_daily` and `gfex_official_daily_partial_report`
record the native `clearPrice`. The same GFEX report establishes both the
price and the contract's inclusion, including listed contracts with zero
traded lots. Join to `cn_option_bars` on `venue`, `product`, `contract`,
and `day`, and include `source` for the corresponding GFEX bars.
Trade prices, volume, open interest and IV belong to their respective
datasets. Historical availability is nullable.

Join expiry evidence to `cn_option_bars` on `source`, `contract`, and `day`.

For `steelhome_dce_iron_option_daily`, a populated `vwap` identifies a unique
turnover total on the CNY 10 lattice implied by the 100-tonne lot and CNY 0.10
per tonne tick. The total must fit the reported OHLC, traded lot count and
printed turnover within one display increment. The increment follows the
digits shown in the source amount, from CNY 100 to CNY 10,000 in the
archive. The bar's source receipt identifies the dated article. Ambiguous
totals leave `vwap` null.
[DCE iron-ore option contract](https://np-newsimg.dfcfw.com/download/A2_cms_f_20240207083605186337?abc7114.pdf=&direct=1)

`cn_option_risk_daily` exposes source-qualified delta, theta, gamma,
vega, and rho. SSE and SZSE exchange risk reports retain every supplied Greek. The contract code,
trading code, and name preserve exchange identifiers, including adjusted
contracts. The `sse_official_option_risk_json` source includes native implied
volatility and preserves reported zeros. The SSE CSV export and both SZSE
sources, `szse_official_option_risk_xlsx` and `szse_official_option_risk_json`,
have null implied volatility. The `sina_cn_etf_option_vendor_risk_v1` source
records Sina's positive IV and its reported delta, theta, gamma and vega.
It keeps rho and historical availability null. Its paired quote and independent
price and volume controls establish the session date. Values retain source units.
The evidence row carries the exchange expiry and its receipt ID.
`evidence_method` identifies a same-session report, two reports bracketing the
bar date, or a report naming the bar date as the first trade or expiry date.
Two reports can also record matching lifecycle terms. The
`reported_contract_lifecycle` method uses a later exchange master that explicitly
reports the contract's first and last trade dates. The exact contract bar falls
after the reported first trade date and before the master date, within that
trading window. The master date records when those terms were observed.
The GFEX `observed_series_expiry` method applies the exchange rule to the
trading calendar and verifies that the exact contract appears in the report
on the calculated expiry and that its entire series disappears from the next
session's report. It records both exchange receipts.
The `calendar_rule_and_last_retained_trade` method records a calculated expiry
when the last positive-volume day retained for the series agrees with the
exchange rule. Its receipt pins the rule, calendar and retained inputs.
For this method, `report_day` is the last retained trade date and the receipt
records when the calculation was made. This evidence is derived.
The DCE `matching_series_expiry_notices` method records an expiry reported by
two independent futures brokers for the exact regular option series. Both
notice publication dates and receipt IDs are retained. Either notice can
postdate the bar, so consumers requiring point-in-time evidence should check
both dates.
The DCE `series_expiry_notice_and_calendar` method pairs a dated broker notice
with a calculation from the regular option rule and retained exchange calendar
evidence. The corroborating receipt preserves the calendar inputs and calculation.
Its `corroborating_report_day` records the calendar circular's publication date.
Check the broker notice date and the receipt timestamps for point-in-time use.
Where two reports support the expiry, the row records both dates and receipt IDs.
Older releases recorded a same-session date or both bracketing dates without
the method column. A missing evidence row indicates unverified expiry for that
bar in this dataset. The bar retains its original price source and recorded
expiry.

For Shanghai and Shenzhen ETF options, `cn_option_flow` exposes the exchanges'
published daily call and put volume and open interest in contracts. Use
`CN:SSE:ETF:510050` or `CN:SZSE:ETF:159915` as the underlying. The
`sse_official_etf_option_daily_totals` and `szse_official_etf_option_daily_totals`
sources each retain one original report per session. The put/call ratios are
fractions computed from the reported counts. The native percentage and its
denominator are recorded in `note`. Historical publication times stay unset.

For DCE iron-ore options, query `cn_option_flow` with underlying `CN:DCE:I`
and source `steelhome_dce_iron_option_flow_v1`. Call and put totals include
the full contract roster in each dated SteelHome report. The put/call ratios
use call volume or call open interest as their denominator. A zero call total
leaves its ratio null. `note` links the underlying report and the flow receipt.

For `CN:SZSE:ETF:159919` on August 19 and 20, 2021, select
`founder_cifco_wind_szse_etf_option_totals` to read the call and put counts
reported by Founder CIFCO Futures from Wind. Open interest differed in the
overlap with Shenzhen's reports. The 21 affected rolling volume averages use
the exchange calendar, the two broker volume counts, and exchange counts on the
other input dates. Each input retains its own receipt.
[Rolling means](/home/vic/data_providers/runtime/var/maintenance/szse-159919-aug2021-historical-broker-20261116/volume_windows.parquet)
[Input receipts](/home/vic/data_providers/runtime/var/maintenance/szse-159919-aug2021-historical-broker-20261116/volume_window_lineage.parquet)

### Reference store

| Dataset | Physical table | Time field | Symbol field | Private |
| --- | --- | --- | --- | --- |
| `cn_option_night_session_rules` | `cn_option_night_session_rules` | `rule_day` | `product` | no |
| `instruments` | `instruments` | — | `underlying` | no |
| `us_earnings_schedule` | `us_earnings_schedule` | `event_day` | `underlying` | no |
| `us_option_adjustments` | `us_option_adjustments` | `effective_day` | `underlying` | no |
| `cn_equity_tradability` | `cn_equity_tradability` | `day` | `instrument_id` | no |
| `cn_etf_share_actions` | `cn_etf_share_actions` | `action_date` | `instrument_id` | no |
| `cn_etf_cash_distributions` | `cn_etf_cash_distributions` | `ex_date` | `instrument_id` | no |
| `cn_index_constituent_observations` | `cn_index_constituent_observations` | `day` | `instrument_id` | no |
| `cn_equity_distribution_observations` | `cn_equity_distribution_observations` | `ex_date` | `instrument_id` | no |
| `option_contracts` | `option_contracts` | — | `underlying` | no |

Use `us_earnings_schedule` for dated evidence of scheduled earnings events.
`evidence_type` identifies an issuer notice or a contemporaneous publisher
report. `known_by` is a conservative availability bound for the information
on that row. A later source can supply a call time in a separate row for the
same event. Scheduled results clocks and timing windows retain the source's
wording and precision. `receipt_id` resolves against `reference_source_receipts`.

For historical reads, pass a timezone-aware `as_of` to the SDK, `--as-of` to
the CLI, or `as_of` to the HTTP data endpoint. The filter keeps rows with
`known_by <= as_of` before applying the limit. The delivered Q8 sample
consists of advance evidence matched to confirmed quarterly results and can
omit canceled or superseded schedules. The `us_earnings_disclosures` dataset
provides the original issuer and EDGAR observations.

`us_option_adjustments` retains the final terms stated for each affected
option root in archived OCC memos. Divide the old strike by `strike_divisor`,
subtract `strike_reduction`, then apply `strike_rounding_increment` when
provided. The position contract multiplier and the price multiplier serve
different purposes. `deliverables` identifies the underlying security and
any cash component or cash formula. `receipt_id` links to the archived memo
through `reference_source_receipts`. `memo_day` is the calendar date printed
on the memo. `available_at` stays null when first-public time is unknown.

Use `cn_etf_share_actions` for issuer-confirmed ETF splits and consolidations.
The ratio is new units per existing unit. The issuer's action date is stored
alongside the record date, ex-date and first trading date when documented.

Use `cn_equity_distribution_observations` for implemented Shanghai and Shenzhen
A-share distributions. The Eastmoney Choice source records gross cash in CNY,
stock dividends in shares, and capitalization transfers in shares, each per ten
shares held. Retain the ex-date, record date, fiscal report date, vendor notice
dates, native status and original receipt. Historical `available_at` remains
null. Non-event dates are absent.

The issuer sources `cninfo_szse_issuer_cash_distribution` and
`sse_issuer_cash_distribution` use implementation notices for Shenzhen and
Shanghai equities. The receipts preserve the actual publication carrier and
the notice's record, ex-dividend and payment dates.

Use `cn_etf_cash_distributions` for issuer-reported ETF cash distributions.
The gross CNY amount is per ten fund units on the recorded share basis.
The dataset preserves record, ex-dividend, payment and notice dates.

### Trades store

| Dataset | Physical table | Time field | Symbol field | Private |
| --- | --- | --- | --- | --- |
| `broker_snapshot_receipts` | `broker_snapshot_receipts` | `source_local_clock` | — | yes |
| `broker_snapshot_positions` | `broker_snapshot_positions` | — | `underlying` | yes |
| `fills` | `fills` | `ts_utc` | `underlying` | yes |
| `accounts` | `account_daily` | `day` | — | yes |
| `broker_export_rows` | `broker_export_rows` | — | — | yes |

## Choosing a dataset

| Need | Starting datasets and cautions |
| --- | --- |
| US raw/adjusted price history | `us_prices`; choose raw OHLC or `adj_*` explicitly |
| Source-specific US daily/minute bars | `us_daily`, `us_minutes`; inspect `source` and timestamps |
| Option trade/daily bars | `us_option_bars`, `us_option_minutes`; these do not substitute for NBBO |
| Five-minute option trade VWAP and count | `us_option_trade_bars_5m`; select Alpaca aggregates or ThetaData OPRA trade-print aggregates by source |
| Retained ThetaData five-minute option trade OHLC and activity | `us_theta_option_trade_bars_5m`; includes source count, volume and a separate session VWAP field |
| Historical sampled option book | `us_option_quotes`; select source, contract and interval, retaining quote age and unknown availability |
| Native intraday vendor Greeks | `us_option_intraday_greeks`; retain model version/units and invalid-input flags |
| Method-separated IV | `iv_observations_v2`, `data_source_registry`, `source_receipts`; do not splice independent methods |
| Actual US futures/FOPs | `us_futures_contracts`, `us_futures_daily`, `us_futures_option_daily`; join stable contract IDs |
| Official settlement values | `us_index_option_settlements` or `us_futures_option_settlements`; distinct products and semantics |
| CN daily/options | `cn_daily`, `cn_equity_daily`, `cn_option_bars`, `cn_option_quotes`; identities and symbol filters differ |
| CN cash-equity reference | `cn_equity_tradability` for verified nontrading dates and `cn_index_constituent_observations` for official dated index rosters |
| Executions | Private `fills`; deduplicate overlapping broker exports |
| Dated Schwab position exports | Private `broker_snapshot_receipts` + `broker_snapshot_positions`; join receipt hash/account |

## Filter and interpretation details

- Date/time bounds apply to the catalog time field, not an arbitrary event or
  publication clock. `source_receipts` selects by retrieval time; settlements by
  expiry; snapshot receipts by a source-local clock label. That last field must
  not be silently interpreted as UTC without a known timezone.
- `cn_daily` selects product codes such as `MA`; add `venue="CZCE"` where supported.
  `cn_products` and `cn_optionable_underlyings` select canonical keys such as
  `CN:CZCE:MA`; `cn_equity_daily` selects its instrument ID.
- In `iv_observations_v2`, select `source="gfex_exchange_reported_series_iv_v1"`
  and a futures contract ID such as `CN:GFEX:LC2701` for GFEX option-series IV.
  `iv_value` is a fraction. The exchange report gives the trading session and
  series code. Expiry and historical availability time are null.
- SDK `contract_ids=[...]` requires a physical `contract_id` column. HTTP uses
  repeated `contract_id`. The CLI has no equivalent option.
- Generic source filtering requires a physical `source` field, and venue filtering
  requires `venue`. Consult `schema` before applying either to a new dataset.
- `symbols=[]` selects nothing; omitted symbols select all. The SDK rejects a
  string in place of a list. Empty contract-ID lists also select nothing.
- SDK `columns=[...]` projects existing fields. `read_tagged` retains attribution
  metadata even when projecting data columns. Plain `read` and `export` retain
  their existing schemas; use [provenance](DATA_PROVENANCE.md) for attribution.
- Reads are deterministic bounded selections, not latest-row queries. A limited
  response or table-wide status range does not establish per-contract coverage.
- `us_option_trade_bars_5m` stores source-reported OHLC, VWAP, contract volume
  and trade count for Alpaca, and computes the same interval fields from
  qualifying raw trade reports for `thetadata_opra_trade_prints_5m_v1`. Both use
  half-open five-minute intervals during regular hours, including early closes.
  Historical availability is null. An absent bar leaves activity unobserved
  for that source. [ThetaData trade conditions](https://thetadata.net/docs/Articles/Errors-Exchanges-Conditions/Trade-Conditions.html)
- `us_theta_option_trade_bars_5m` projects the published
  `us_option_reference_bars` reports through the SDK, CLI and HTTP API.
  It retains source receipt hashes and report revisions. An interval with
  `activity_state=source_zero_count_and_volume` has explicit zero values in
  the retained report. Check request bounds before treating that value as
  a complete-interval zero. Some requests ended at the start of the final
  interval and returned partial final bars. `vendor_session_vwap` has the
  provider's documented session basis. Select `us_option_trade_bars_5m` for
  interval VWAP.
  [ThetaData historical option OHLC](https://thetadata.net/docs/operations/option_history_ohlc.html)
- Catalog privacy is an accidental-disclosure guard, not an operating-system ACL.
  Public-only releases cannot supply private tables even when private SDK access
  is requested.

`broker_snapshot_positions` has no generic time filter. Join it to receipts to
select a dated snapshot. Unknown `source_timezone` / `source_event_utc` stay null;
`ingested_at` is processing time. Parsed nonzero option rows do not establish a
complete account or prove omitted positions are flat.

## Schema, partitions and evolution

The publication manifest records logical types, primary keys, counts, checksums,
source descriptors and exact files. It is the release-specific schema authority.
The catalog records filter routing, not full schemas or every key constraint.

Most temporal tables use yearly partitions. `option_nbbo` and
`option_intraday_greeks` use UTC-day partitions; `iv_observations_v2` uses source
and calendar month. Undated/non-temporal fields use an unpartitioned representation;
null temporal values remain separate and empty tables retain typed files. Readers
follow manifest paths rather than assuming a directory layout or globbing files.

Earlier releases may use older layouts. They remain immutable and readable through
their own manifests. Later manifests may reference earlier files; never delete a
snapshot directory by age. JSON and 128-bit integers have lossless logical-type
restoration through lake readers. See [Architecture](ARCHITECTURE.md) and
[Data access](DATA_ACCESS.md) for publication and export behavior.
Ordered SDK exports fall back to temporary sorted Parquet runs and a bounded
merge when wide results exceed the reader memory budget. The final export keeps
its logical schema, bound filters and row ordering.

When adding or changing a dataset, update the owning schema, catalog, ingestion
and consumer contract together. Regenerate/check this mapping against the catalog,
run the relevant isolated tests, and record any breaking migration explicitly.
