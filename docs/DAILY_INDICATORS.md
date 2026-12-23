# Source-qualified US/CN daily calculation graph

This page preserves dated delivery/method evidence. For current acquisition scope,
see requirements (local `requirements/README.md`); for live status, see
[Operations](OPERATIONS.md). Counts and “current” results below refer to their
recorded run, not a continuously refreshed coverage claim.

## US SIP relative volume and Parkinson volatility

Release `20261119T103643Z_79c0ee66` publishes 96 values for each method
on the 32-symbol shortlist across November 16–18, 2026. The inputs
reconcile to 736 original Alpaca SIP OHLCV rows and the source's
trading calendar for the 23 relevant sessions.

- `relative_volume_us_sip_prior20_shortlist_v1` divides the current
  session's share volume by the mean volume of the 20 preceding
  scheduled sessions.
- `parkinson_volatility_20_us_sip_shortlist_v1` uses 20 consecutive
  sessions including the current close and computes
  `sqrt(252 * mean(log(high / low)^2) / (4 * log(2)))`.
  The value is an annualized fraction. An independent Decimal
  calculation and two hand-computed cases checked the formula.

Both methods retain the calendar and original bar receipt IDs in
`daily_indicators.lineage`. Historical availability and exact BRAIN
equivalence remain unverified.
[Verified DuckDB and Parquet delivery](/home/vic/data_providers/runtime/var/maintenance/cn-shinny-futures-breadth-minute-20261119/delivery/verified-delivery.json)
[Relative-volume proof](/home/vic/data_providers/runtime/var/maintenance/us-sip-relative-volume-recent-20261119/stage-proof.json)
[Parkinson proof](/home/vic/data_providers/runtime/var/maintenance/us-sip-parkinson-volatility-recent-20261119/stage-proof.json)
[Alpaca trading calendar](https://docs.alpaca.markets/us/reference/legacycalendar)

Release `20261119T112119Z_2926150e` adds the November 13, 2026 value of
`parkinson_volatility_20_us_sip_frozen_cohort_v1` for 4,228 of the 4,381 names in the
fixed US cohort. The method uses the same consecutive 20-session formula as
the shortlist and independently checks each value with Decimal arithmetic.
The staged inputs matched 87,064 original SIP OHLCV rows.
Of the 153 remaining names, 139 lack at least one required daily bar and 14
lack a strict Alpaca symbol mapping. All 276 missing bar keys for mapped names
have an earlier source request or claim.
[Frozen-cohort indicator evidence](/home/vic/data_providers/runtime/var/maintenance/us-sip-parkinson-volatility-frozen4381-20261119/stage-proof.json)
[Residual source audit](/home/vic/data_providers/runtime/var/maintenance/us-sip-parkinson-volatility-frozen4381-20261119/residual-source-audit.json)
[Verified delivery](/home/vic/data_providers/runtime/var/maintenance/cn-shinny-futures-industrial-minute-20261119/delivery/verified-delivery.json)

## US SIP intraday OHLC volatility

Release `20261119T122200Z_0de77d46` publishes `rogers_satchell_us_sip_raw_session_ohlc_frozen_cohort_v1` from
retained Alpaca SIP raw OHLC across the frozen US cohort. It adds
69,128 five-session, 47,299 ten-session, and
4,228 twenty-session values. The latest endpoint is November
13, 2026. The inputs reconcile to 87,090 original SIP
bars, including 26 bars with
verified date-specific symbol identities. Historical availability and
equivalence to BRAIN remain unverified.
[OHLC indicator and endpoint coverage](/home/vic/data_providers/runtime/var/maintenance/us-sip-ohlc-intraday-volatility-20261119/stage-proof.json)
[Verified delivery](/home/vic/data_providers/runtime/var/maintenance/cn-shinny-futures-new-products-minute-20261119/delivery/verified-delivery.json)

For each session, calculate
`ln(H/O) * ln(H/C) + ln(L/O) * ln(L/C)` from the four raw prices.
For each complete consecutive window of 5, 10, or 20 exchange sessions
ending on the row date, report `sqrt(252 * mean(session_variance))` as an
annualized fraction. Every window retains its bar and calendar receipt
IDs. An independent Decimal calculation verifies all produced values.
[Rogers and Satchell, equation 2](https://www.skokholm.co.uk/wp-content/uploads/2016/01/R_Satchell_HLOC.pdf)

## Retained US SIP VWAP and longer OHLC windows

Release `20261119T132034Z_c93055cf` adds 15,507 source-reported Alpaca SIP daily
VWAP values from January 2021 through November 18, 2026, including all 96
shortlist stock-days on November 16–18. Each VWAP comes from the native
`vw` field and a receipt that reproduces the published raw OHLCV bar.
Of 48,079 targeted stock-days still missing SIP VWAP,
47,816 have a
separately published Massive VWAP. Their source tags remain distinct.
[Native SIP VWAP verification](/home/vic/data_providers/runtime/var/maintenance/us-sip-retained-native-vwap-gaps-20261119/stage-proof.json)
[Cross-source coverage](/home/vic/data_providers/runtime/var/maintenance/us-sip-retained-native-vwap-gaps-20261119/cross-source-residual-audit.json)
[Alpaca trade eligibility for VWAP](https://docs.alpaca.markets/us/docs/market-data-faq#how-are-bars-calculated)

It also adds 54,505 Rogers–Satchell intraday volatility values over
60, 120, 252, 500 and 1,000 consecutive sessions for ten US stocks and ETFs.
The calculation uses 14,755 receipt-backed
raw SIP bars and 1,477 Alpaca calendar sessions from
January 2021 through November 18, 2026. Missing scheduled inputs leave a
window open. The method's annualization uses 252 sessions, and it retains
a receipt manifest for every window. Historical availability and BRAIN
equivalence remain unverified.
[Long-window proof](/home/vic/data_providers/runtime/var/maintenance/us-sip-retained-long-ohlc-volatility-20261119/stage-proof.json)
[Receipt manifest](/home/vic/data_providers/runtime/var/maintenance/us-sip-retained-long-ohlc-volatility-20261119/daily-input-lineage.json)
[Rogers and Satchell, equation 2](https://www.skokholm.co.uk/wp-content/uploads/2016/01/R_Satchell_HLOC.pdf)

## Mainland Sina forward-adjustment multipliers

Query `daily_indicators` with source `sina_cn_stock_qfq_factors` and method
`sina_qfq_native_price_multiplier_v1`. Each value is the reciprocal of the
latest Sina divisor effective on the bar date. Multiplying raw prices by
this value reconstructs the recorded forward-adjusted prices, subject to
floating-point precision. Lineage records the original divisor text,
effective date, factor receipt, and corresponding unadjusted price receipt.
Historical availability and BRAIN's dividend adjustment convention remain
unverified. [Verification and coverage](/home/vic/data_providers/runtime/var/maintenance/cn-sina-daily-adjustment-multipliers-20261115/stage-proof.json)

Futu uses source `futu_cn_corporate_action_terms` and method
`futu_native_corporate_actions_forward_terms_v1`. Its two daily fields are
`daily_forward_adjustment_price_multiplier` and
`daily_forward_adjustment_price_offset`. Apply the multiplier to the raw price
and add the offset in CNY. Both fields link to the original protocol response
and the two price-history receipts. [Futu verification](/home/vic/data_providers/runtime/var/maintenance/cn-futu-native-adjustment-terms-20261115/stage-proof.json) [Futu formula](https://openapi.futunn.com/futu-api-doc/quote/get-rehab.html)

The separate method `issuer_disclosed_reorganization_issued_share_counts_v1`
records the before, issued and after share counts on the reported completion
date for two restructurings. These counts describe specific corporate events.
[Issuer receipts and coverage](/home/vic/data_providers/runtime/var/maintenance/cn-futu-native-adjustment-terms-20261115/distribution-reconciliation/issuer-capital-stage-proof.json)

## Consecutive-session log return and relative volume

Release `20261115T041945Z_ff1fc791` published the four mainland and US methods below. The 17,230,790 rows matched canonical DuckDB and published Parquet. [Release verification](/home/vic/data_providers/runtime/var/maintenance/cn-cash-relative-volume-log-return-20261115/verified-delivery.json)

Independent recomputation matched 8,685,676 staged rows for the 1,800 mainland
stocks in the November 11, 2026 rosters. The log-return method
`log_return_cn_cash_consecutive_adjusted_v1` uses the natural log of the ratio
of adjusted closes on adjacent scheduled sessions. Sina and Futu retain
their source identities and adjustment receipts.

The relative-volume methods divide the current raw volume by the mean of
the 20 preceding scheduled sessions for the same instrument and source.
Incomplete windows and zero denominators produce NULL on the mainland stage.
The US stages contain defined ratios for 8,515,558 Yahoo observations through
October 22 and 29,556 Alpaca SIP observations through November 13. The initial
Yahoo 2014 session uses the retained 2013 warmup. Historical availability and
BRAIN value equivalence remain unverified.
[Mainland verification](/home/vic/data_providers/runtime/var/maintenance/cn-cash-relative-volume-log-return-20261115/independent-stage-proof.json)
[US verification](/home/vic/data_providers/runtime/var/maintenance/us-cash-relative-volume-20261115/independent-stage-proof.json)

The staged method `relative_volume_us_sip_prior20_shortlist_v1` supplies
November 13 values for all 32 names in the fixed screener shortlist. It uses
raw daily SIP volume for the current session and the 20 prior Alpaca US equity
sessions, and requires receipt-backed OHLCV on all 21 dates. The stage
references two original Alpaca responses restored for five October 16 bars.
The output uses the source ticker identity `US:ALPACA:<canonical-ticker>`
for this dated shortlist observation. Historical availability remains unknown.
[Stage and source verification](/home/vic/data_providers/runtime/var/maintenance/us-cash-relative-volume-20261115/shortlist-complete-lineage-stage-proof.json)
[Independent calculation](/home/vic/data_providers/runtime/var/maintenance/us-cash-relative-volume-20261115/shortlist-independent-verification.json)

The staged method `relative_volume_us_sip_prior20_frozen_cohort_v1` supplies
4,082 November 13 values for the frozen 4,381-name cohort. It uses the same
21-session raw SIP calculation and source ticker identity as the shortlist
method. Receipt verification matched all 91,282 retained OHLCV keys, including
49,426 whose canonical bars previously lacked receipt links. The other 299
names need one or more bars.
[Independent stage verification](/home/vic/data_providers/runtime/var/maintenance/us-cash-relative-volume-20261115/frozen4381-sip-relative-volume-complete-archive-independent-verification.json)

The October 16 follow-up adds 146 native SIP bars and completes 146 more windows. Release `20261115T045805Z_9f36fda7` publishes all 4,228 November 13 frozen-cohort values and 32 shortlist values. [Published frozen-cohort readback](/home/vic/data_providers/runtime/var/maintenance/us-cash-relative-volume-20261115/frozen4381-sip-relative-volume-verified-delivery.json) [Follow-up stage and formula verification](/home/vic/data_providers/runtime/var/maintenance/us-sip-frozen4381-oct16-untouched-20261115/stage-proof.json)

## Retained-market expansion — 2026-11-15

Release `20261115T033815Z_e93091fc` adds 2,342,180 forward-adjusted daily bars and 13,884,426 observed-bar and consecutive-session indicator rows for the November 11 CSI 1000 cohort. Sina covers 987 stocks and Futu covers 13. The adjusted and raw stock-date keys match across all 1,000 stocks. Both SDK backends return all 998 adjusted bars for the November 13 session. Historical availability remains unverified. [Verified release](/home/vic/data_providers/runtime/var/maintenance/cn-sina-csi1000-calendar-pv-20261115/verified-delivery.json) [Cohort endpoint verification](/home/vic/data_providers/runtime/var/maintenance/cn-sina-csi1000-calendar-pv-20261115/cohort-endpoint-verification.json)

Release `20261115T025918Z_a65f146b` adds 2,342,180 raw Sina daily bars and 6,942,213 observed-bar indicator rows for all 1,000 stocks in the November 11 CSI 1000 cohort. It also adds 7,310 Futu raw bars, 7,310 Futu forward-adjusted bars, and 43,236 indicator rows for the three CSI 500 stocks without usable Sina factors. The Futu methods use the Futu adjusted close and its independently retained raw volume. The November 13 raw endpoints cover all 1,797 eligible stocks across the three dated cohorts. [Verified release](/home/vic/data_providers/runtime/var/maintenance/cn-sina-csi1000-equity-cash-20261115/delivery/verified-delivery.json) [Source and endpoint verification](/home/vic/data_providers/runtime/var/maintenance/cn-sina-csi1000-equity-cash-20261115/delivery/cohort-endpoint-verification.json)

Release `20261115T023540Z_9a8235b7` adds 1,237,712 Sina forward-adjusted daily bars and 7,329,780 daily indicators for 497 CSI 500 stocks. The observed-bar and consecutive-session methods each supply 3,664,890 indicator rows with source factor and raw bar receipts. The consecutive-session method uses the published mainland cash calendar. Historical availability remains unverified. [Verified release](/home/vic/data_providers/runtime/var/maintenance/cn-sina-csi500-calendar-pv-20261115/verified-delivery.json)

Release `20261115T021438Z_fb92e532` adds 1,245,022 raw Sina daily bars and 3,686,508 indicator rows for the 500 stocks on the November 11, 2026 CSI 500 constituent workbook. The indicators use `observed_bar_raw_cn_equity_pv_v1` and preserve corporate-action effects in raw prices and Sina’s native volume units. In the 497-session comparison, exchange and issuer records account for all 1,662 missing stock-date pairs. [Verified release](/home/vic/data_providers/runtime/var/maintenance/cn-sina-csi500-equity-cash-20261115/verified-delivery.json) [Tradability reconciliation](/home/vic/data_providers/runtime/var/maintenance/cn-sina-csi500-equity-cash-20261115/verified-recent-tradability.json)

Release `20261115T015901Z_37af5728` adds 3,188 observed cash sessions per venue for SSE and SZSE and 2,399,793 indicator rows for the 300 stocks in the November 11 CSI 300 and SSE 50 cohort. Method `consecutive_cn_cash_sessions_qfq_pv_v1` measures the return from the previous scheduled session using Sina qfq closes. The 20-session realized-volatility window uses 20 adjacent returns from 21 closes. The inclusive 20-session mean uses raw volume in native Sina units. Incomplete windows remain null. All 300 stocks have all three values on November 13. Independent calculation, DuckDB and Parquet readback, and the changed-partition checks passed. [Verified release](/home/vic/data_providers/runtime/var/maintenance/cn-sina-csi-calendar-pv-20261115/verified-delivery.json) [Incomplete-window audit](/home/vic/data_providers/runtime/var/maintenance/cn-sina-csi-calendar-pv-20261115/recent-incomplete-window-audit.json)

Release `20261115T014515Z_44b56a95` adds 811,671 forward-adjusted (qfq) daily bars and 2,399,793 indicator rows for 300 mainland stocks. Adjusted prices divide each raw OHLC value by the last Sina factor effective on that date, preserving precision from the factor snapshot. The release ties adjusted bars and indicators to 300 factor receipts and the published raw bars. The qfq method is `observed_bar_sina_qfq_pv_v1`. Historical factor availability remains unverified. [Verified qfq release](/home/vic/data_providers/runtime/var/maintenance/cn-sina-csi-qfq-factors-20261115/verified-delivery.json)

Release `20261115T013352Z_644488d3` adds 811,671 raw Sina daily bars for 300 Shanghai and Shenzhen stocks and 3,188 for SSE ETF 510050, including its 20 newly covered sessions through November 13. The stock cohort comes from the November 11, 2026 CSI 300 and SSE 50 constituent workbooks. Stock indicators use `observed_bar_raw_cn_equity_pv_v1` and retain raw price effects from corporate actions. All 2,409,174 indicator rows, the bars and 301 receipt envelopes matched in DuckDB and Parquet. Volume quantities use native source units. [Verified Sina delivery](/home/vic/data_providers/runtime/var/maintenance/cn-sina-csi-equity-cash-20261115/delivery/verified-delivery.json)

Release `20261115T012239Z_c11a3277` adds 44,060 Eastmoney raw and qfq bars and 64,992 observed-bar indicator rows for eight mainland ETF option underlyings. All eight cover the 497 retained calendar sessions through November 13, 2026. Returns and volatility use the qfq snapshot. The prior-volume window uses raw volume in native vendor units. Each adjusted bar and related calculation links to its receipt. [Verified ETF delivery](/home/vic/data_providers/runtime/var/maintenance/cn-option-etf-cash-pv-20261115/verified-delivery.json)

Release `20261115T010407Z_3db299a5` adds 8,073 Eastmoney daily OHLC bars across SSE 50, CSI 300 and CSI 1000 for October 2013 through October 28, 2024. Each index now has 3,188 retained dates through November 13, 2026. The release adds 23,670 observed-bar indicator rows and fills 63 earlier return and volatility gaps at the October 2024 boundary. The calculation windows carry the applicable source receipt IDs. Index volume remains null. [Verified cash-index delivery](/home/vic/data_providers/runtime/var/maintenance/cffex-cash-index-early-pv-20261115/delivery/verified-delivery.json)

Release `20261115T005522Z_ef6ec50e` adds 32,225 inclusive 20-session volume means drawn entirely from retained raw Alpaca SIP bars for 2,669 dated equity tickers. The method `trailing_20_us_sessions_sip_dated_membership_v1` covers October 28 through November 13, with 2,548 complete windows on November 13. IDs use `US:ALPACA:<canonical-ticker>:<membership-start>`. The calculation uses resolved IBKR ticker spellings and requires all 20 bars within one dated membership interval. DuckDB, Parquet and the API matched the staged values. [Verified SIP delivery](/home/vic/data_providers/runtime/var/maintenance/us-core-sip-adv20-20261115/verified-delivery.json)

Release `20261115T003347Z_a13574a7` adds 8,527,365 complete mean-volume values over 4,964 US equity tickers to `daily_indicators`. The `trailing_20_session_mean_volume` field under method `trailing_20_us_sessions_dated_membership_v1` uses the Alpaca US core equity calendar for an inclusive 20-session mean of raw Yahoo share volume. All 20 scheduled sessions must have a valid volume in the same dated membership interval. The result carries links to the first and last calendar receipts used in the window. It maps to the local interpretation of BRAIN field `pv:pv1:adv20`. Historical availability and exact BRAIN value equivalence remain unverified. [Alpaca calendar documentation](https://docs.alpaca.markets/us/reference/legacycalendar) [DuckDB, Parquet and API readback](/home/vic/data_providers/runtime/var/maintenance/us-core-calendar-20261115/verified-delivery.json)

The 3,301 source-qualified session observations span October 1, 2013 through November 13, 2026 and include 28 early closes. All 21 comparable dated NYSE holiday and early-close entries agree with the Alpaca schedule. The volume history runs through October 22, the Yahoo input cutoff. The calendar excludes six zero-volume Yahoo observations on dates outside the scheduled sessions. The dated universe has 629,006 candidate sessions without a current bar, including 10,335 within an interval's observed date span. Another 118,233 sessions with a current bar lack a complete valid 20-session window. [NYSE calendar comparison](/home/vic/data_providers/runtime/var/maintenance/us-core-calendar-20261115/calendar-corroboration.json) [Complete window verification](/home/vic/data_providers/runtime/var/maintenance/us-core-calendar-20261115/all-window-verification.json) [Gap counts and dated keys](/home/vic/data_providers/runtime/var/maintenance/us-core-calendar-20261115/session-gap-proof.json)

September 22 and October 21, 2026 account for 4,301 of the 10,335 interior Yahoo absences. The retained alternate bar candidates match 2,204 of the interior date-symbol keys by stored ticker and date. The Yahoo windows require Yahoo inputs throughout. The generic calendar has nine dates missing from its overlap with the source schedule and an open entry for June 1, 2024 derived from option bars. The source-specific schedule governs the new calculation. [Alternate source candidates](/home/vic/data_providers/runtime/var/maintenance/us-core-calendar-20261115/interior-alternative-proof.json) [Generic calendar differences](/home/vic/data_providers/runtime/var/maintenance/us-core-calendar-20261115/stage-proof.json)

Release `20261115T001615Z_39e25aec` adds 25,936,812 rows to `daily_indicators`, including 25,807,083 non-null values. The `observed_bar_pv_dated_membership_v1` method uses 8,645,604 retained Yahoo equity bars over 4,982 ticker labels from January 1, 2014 through October 22, 2026. It produces 8,642,425 observed close returns, 8,582,329 prior-20-observation volume means, and 8,582,329 annualized realized-volatility values. Windows can warm up from October 2013. Returns use the latest vendor-adjusted close and volume means use raw shares.

The method admits dates covered by at least one of nine retained equity index membership histories, including the start and excluding the removal date. Overlapping or adjacent dated intervals are combined, and windows restart after membership gaps. Unknown dates and quarantined labels are excluded. IDs have the form `US:YAHOO:<ticker>:<membership-start>` and describe the source ticker during that interval. The retained observed US calendar covers 1,903,904 of the input bar dates. Permanent security identity, session continuity, historical input availability and exact BRAIN equivalence remain unverified. [Exact date coverage](/home/vic/data_providers/runtime/var/maintenance/us-dated-equity-pv-20261115/date-scope-proof.json) [Calendar overlap](/home/vic/data_providers/runtime/var/maintenance/us-dated-equity-pv-20261115/calendar-overlap-audit.json) [Independent formula checks](/home/vic/data_providers/runtime/var/maintenance/us-dated-equity-pv-20261115/formula-proof.json) [DuckDB, Parquet and API readback](/home/vic/data_providers/runtime/var/maintenance/us-dated-equity-pv-20261115/verified-delivery.json)

Release `20261115T000502Z_ce2306c9` expands the three existing `observed_bar_pv_v1` fields by 2,097,846 rows and 1,891,743 non-null values through November 13. New rows by market are CN 1,534,005 rows over 2,239 identities, US 563,841 rows over 1,284 identities. All 23,748 overlapping historical values stayed in place after numeric comparison. The futures calculation reads source-qualified contract series. US instruments must match the futures contract master. The mainland China calculation uses four-digit delivery codes. The fixed US cash group uses raw Alpaca SIP, and the three mainland China index volume fields remain null. Calendar continuity and historical availability remain unverified. [Stage scope and counts](/home/vic/data_providers/runtime/var/maintenance/brain-observed-pv-coverage-20261115/stage-proof.json) [Independent formula and API readback](/home/vic/data_providers/runtime/var/maintenance/brain-observed-pv-coverage-20261115/independent-readback.json)

The `cn_option_flow` dataset adds 23,912 product-session-source rows from 6,730,476 retained listed-option bars across CFFEX, CZCE, GFEX, INE and SHFE. Query with a venue-qualified product identity such as `CN:GFEX:PS`. Volume and open interest sum the retained calls and puts separately. Both put/call ratios use their respective call total as denominator, with a null ratio for zero or missing call totals. The `note` field records the pinned input release, counts per side and unknown open-interest availability. The aggregates describe the retained exchange reports and leave unobserved contracts out. Exact BRAIN field equivalence remains open. [Option-flow counts and method](/home/vic/data_providers/runtime/var/maintenance/brain-cn-option-flow-20261115/stage-proof.json)

## CN cash ETF extension — 2026-10-18

Published in **`20261018T022317Z_ce0c0a4a`**, with 460 verified Parquet partitions.
Data-container and actual QC-host SDK reads passed. BRAIN independently
recomputed all 43,050 indicator rows (42,070 values and 980 NULL cases) from
source data using Python statistics; all matched. This is partial acceptance of
the three local methods, not broad-market completion or exact BRAIN equivalence.
The independent report and its source hash are retained under
`runtime/var/maintenance/consumer-monitor/brain-provider-validation-latest.json`
and `brain-provider-validation-receipt.json`.

`CN:SSE:ETF:510050` now has receipted raw and qfq-adjusted history: **3,168
sessions per convention** from the requested October 2013 warmup window through
2026-10-16. The same three local calculation methods yield **9,321 non-NULL
values** over 3,107 dates from 2014-01-02. Total canonical calculation rows are
now 43,050, with 42,070 non-NULL values across the US/CN scopes below.

Raw inputs use the new `cn_equity_daily` MarketData dataset in `cn_market.duckdb`.
Raw and qfq observations have separate adjustment keys. Price geometry, exact
raw/adjusted date-set agreement, identity, finite values and source hashes are
verified before transactional merges. Successful receipts are reused on resume;
invalid HTTP-200 payloads do not count as successful history. An initial source
connection failure was retained and recovery reused already successful responses.

The source's numeric volume and turnover are preserved without guessing a share
scale or currency. Volume unit is `vendor_native_unverified`, currency and source
availability are NULL. The mean-volume field therefore also carries that unit;
it must not enter a five-million-share test. Returns and volatility use the qfq
snapshot, with historical adjustment availability and calendar continuity still
unknown. Strict PIT acceptance and exact BRAIN equivalence remain unestablished.

This calculation uses freshly hashed HTTP entity bodies, so its `input_release`
is NULL; full source receipt references/hashes are embedded in lineage. The raw
and calculated tables are published together in one output release. That is
distinct from the earlier graph's inputs from an already published lake release.

Receipt/report root: `runtime/var/maintenance/cn-etf-510050-20261018/`, with the
verified run at `run-20261018T021046783308Z/report.json`. Publication proof is
`.local/cn-etf-publication.json`. Reproduce through
`./scripts/native.sh python -m data_providers.jobs.history.maintain_cn_etf` on the host.
This is one CN ETF input, not broad CN equity coverage or an options archive.

```python
from data_providers import MarketData

m = MarketData(backend="parquet")
native = m.read("cn_equity_daily", symbols=["CN:SSE:ETF:510050"],
                start="2026-10-01", end="2026-10-16")
derived = m.read("daily_indicators", symbols=["CN:SSE:ETF:510050"],
                 start="2026-10-01", end="2026-10-16")
# Preserve each record's adjustment, units and quality when forming panels.
```

Source route/adjustment documentation:
[AKShare ETF history](https://akshare.akfamily.xyz/data/fund/fund_public.html).

## Initial US/CN futures calculation release

Published release: `20261018T020100Z_7ea8c073`, 446 verified Parquet partitions.
QC's actual host interpreter and the screener container both verified the SDK,
33,729 indicator rows / 32,749 non-NULL values, preserved futures-IV values and
2,046 catalog families containing all 3,352 original definition variants.

`daily_indicators` is a MarketData dataset in canonical `market_history.duckdb`
and the immutable Parquet lake. The first calculation run is
`runtime/var/maintenance/daily-pv-20261018T020011959461Z/report.json`, using input
release `20261018T015546Z_f666d450`. Source downloads are independent of these
read-only calculations; no new network history or database backup was created.

Method `observed_bar_pv_v1` partitions by market, venue, instrument and source:

| Field ID | Formula / timing | Units |
| --- | --- | --- |
| close_return_since_previous_observation | P(t) / P(previous observed date) - 1 | fraction |
| prior_20_observation_mean_volume | mean of exactly 20 preceding source bars, excluding current | shares for US, contracts for CN futures |
| realized_volatility_20_observation | sample standard deviation of 20 simple observed returns, ddof=1, multiplied by sqrt(252) | decimal annualized using 252 observations |

These names deliberately describe observations. Calendar continuity is not
verified, so a return is not automatically a consecutive-session daily return.
The volatility is historical realized volatility, never substituted for IV.

Historical BaoStock share-volume stages also calculate already-published
BaoStock daily VWAP and exchange-reference simple and log returns for the
newly recovered bars. The same stage carries BaoStock's reported turnover
once that method is published. Each value links to the original report, and an
independent calculation checks its raw close, reference price or traded
notional and shares. An unavailable reference price leaves the returns
absent for that stock-day. The November 15 isolated preview verified
61,344 stock-days for all three methods. [Preview proof](/home/vic/data_providers/runtime/var/maintenance/cn-baostock-share-volume-middle02-retained-20261115/incremental-pv-isolated-proof.json)

`baostock_native_a_share_float_turnover_v1` stores the reported `turn`
percentage divided by 100. BaoStock defines its denominator as circulating
shares on the session date. The lineage preserves the source's percentage
text, reported traded shares and receipt. Historical availability and BRAIN
equivalence remain open. The initial stage contains 297,450 readings from 364
reports. The incremental check verified another 61,344 readings from the
retained follow-up. [Native turnover evidence](/home/vic/data_providers/runtime/var/maintenance/cn-baostock-native-turnover-staged-20261115/stage-proof.json) [Incremental readback](/home/vic/data_providers/runtime/var/maintenance/cn-baostock-share-volume-middle02-retained-20261115/incremental-turnover-isolated-proof.json)
GFEX outright futures use actual-contract instrument IDs such as
`CN:GFEX:FUT:PS2701` and source `gfex_official_daily`.
`gfex_reported_futures_notional_v1` stores the exchange's reported daily
turnover as `traded_notional` in CNY. `gfex_futures_turnover_vwap_v1`
stores `daily_vwap` as reported turnover divided by traded lots and quote
units per lot. Its units are CNY per tonne for LC, PS and SI and CNY per
gram for PD and PT. Positive-volume rows must reconcile to the applicable
trading tick and the native session prices. Zero-volume or unqualified
sessions omit the VWAP. Lineage retains the raw amount, volume, prices and
source receipt. Historical availability remains null.
[GFEX contract specifications](https://www.gfex.com.cn/)
[GFEX lithium carbonate tick-change notice](https://www.ccbfutures.com/main/a/20241206/70504.shtml)

CFFEX outright futures use actual-contract IDs such as `CN:CFFEX:FUT:IF2612`
and source `cffex_official_daily`. `cffex_reported_futures_notional_v1`
converts the reported `成交金额` from CNY ten-thousands to CNY.
`cffex_futures_turnover_vwap_v1` divides that notional by exchange-reported
lots and the applicable contract multiplier. Results use index points for
equity-index futures and CNY per CNY 100 face value for Treasury futures.
Lineage includes the original exchange receipt and archive member where
applicable. Historical availability remains null.
[CFFEX index-futures specifications](https://www.cffex.com.cn/u/cms/www/202207/18190308vxpv.pdf)
[CFFEX two-year Treasury tick notice](https://www.ciccwmf.cn/gsgg/86778.jhtml)
[CFFEX 30-year Treasury rules](https://np-newsimg.dfcfw.com/download/A2_cms_f_20230414214217120692?abc9304.pdf=&direct=1)

SHFE and INE outright futures use actual-contract IDs such as
`CN:SHFE:FUT:CU2612` and `CN:INE:FUT:SC2612` under `shfe_official_daily`.
`shfe_ine_reported_futures_notional_v1` converts reported `TURNOVER` from
CNY ten-thousands to CNY. `shfe_ine_futures_turnover_vwap_v1` divides
that amount by the reported lots and the exchange contract multiplier.
The final crude-oil reports include trades at settlement in both turnover
and volume. Their native settlement prices and reported offsets bound
those lots in the VWAP check. The freight-index futures tick changed from
0.1 to 0.5 points on May 11, 2026. Zero-volume sessions omit VWAP.
Lineage retains the native contract, amount, lots, prices and receipt.
Historical availability remains null.
[Exchange product units](https://www.shfe.com.cn/reports/tradedata/dailyandweeklydata/?query_product_code=cu_f)
[INE daily reporting rules](https://www.ine.cn/reports/tradedata/dailyandweeklydata/)
[Freight-index tick notice](https://www.shfe.cn/publicnotice/notice/202601/t20260116_830124.html)

CZCE outright futures use the exchange's dated native contract codes, such as
`CN:CZCE:FUT:CY709`, under `czce_official_daily`.
`czce_reported_futures_notional_v1` converts the printed `成交额(万元)`
to CNY and retains the CNY 100 display precision.
`czce_futures_identified_trade_price_vwap_v1` provides VWAP in CNY per
tonne when the session prices and traded lot count determine the price of
every lot. A flat session has one trade price. On a nonflat session,
opening and closing prices account for separate lots and each other
reported extreme requires one lot. The implied notional must reconcile
to the printed turnover within one display increment. Lineage records the
report receipt and the multiplier evidence. Historical availability remains null.
[CZCE price definitions](https://www.czce.com.cn/cn/uploadfile/2023/04/27/20230427112409129.pdf)

DCE outright futures turnover is available through `steelhome_dce_reported_daily`
using dated contracts such as `CN:DCE:FUT:M2701`.
`steelhome_dce_reported_futures_notional_v1` records the printed amount in CNY
and retains each row's displayed precision. The historic articles show whole
amounts or up to two decimal places in CNY 10,000 units. Traded contract-dates
qualify when the amount fits the reported high and low under single-sided lot
counting and the checked contract multiplier.
`steelhome_dce_futures_identified_trade_price_vwap_v1`
publishes VWAP in the contract's quoted price unit when the reported OHLC and
lot count determine all trade prices and the implied notional reconciles to
the printed turnover. Lineage retains the original dated article, lot terms,
and price and volume inputs. Historical availability remains null.

Missing inputs and incomplete warmup produce NULL with a reason; zero volatility
is preserved. No missing sessions are forward filled.

US inputs are SPY/QQQ vendor-adjusted close with raw source share volume, using
pre-2014 observations for warmup. The latest adjusted snapshot is not established
as a historically available corporate-action revision. US listing venue is
unknown in this calculation and remains `UNSPECIFIED_US`.

CN inputs are source-native DCE M individual futures contracts from `sina_contract`.
Four-digit delivery-month codes and venue qualify identities; each contract has
its own windows, with no continuous-contract or root-level roll splicing.
Source contract volume conventions are preserved rather than equated with shares.
CN equity/ETF inputs, more products and earlier expired contracts remain pending.
The first stored date below is not a claim of source or product inception.

| Market | Instruments | Rows, including NULL warmup | Actual non-NULL values | Stored output dates |
| --- | ---: | ---: | ---: | --- |
| US | 2 | 19,302 | 19,302 | 2014-01-02–2026-10-16 |
| CN | 24 delivery contracts | 14,427 | 13,447 | 2023-11-15–2026-10-16 |

Record identity includes market, venue, instrument, day, source, method and field.
Each record carries units, nullable historical `available_at`, calculation time,
input release, quality and JSON lineage. Lineage records the previous observed
date, price convention, sample-standard-deviation and annualization parameters.
Retrieval time is not invented from calculation time. All values currently have
unknown historical availability, so strict point-in-time eligibility remains
unestablished. These local methods do not assert exact BRAIN equivalence.

```python
from data_providers import MarketData
from data_providers.lake import connect_store

m = MarketData(backend="parquet", release="20261018T020100Z_7ea8c073")
us = m.read("daily_indicators", symbols=["US:EQUITY:SPY"],
            start="2026-10-01", end="2026-10-16")
cn = m.read("daily_indicators", symbols=["CN:DCE:FUT:M2701"],
            start="2026-10-01", end="2026-10-16")
with connect_store(m.home, "history", release=m.release.id) as c:
    panel = c.execute("""
        SELECT market, instrument_id, day, field_id, value, units, quality
        FROM daily_indicators
        WHERE method_id='observed_bar_pv_v1' AND day >= DATE '2026-10-01'
          AND field_id='prior_20_observation_mean_volume'
        ORDER BY market, instrument_id, day
    """).fetchall()
# Large selections use m.export('daily_indicators', output_directory, ...).
# Normal reads never download data, and retain the SDK's explicit row limit.
```

Existing aligned CN options primitives remain available through `cn_option_bars`
and SQL over `connect_store(m.home, 'cn', release=m.release.id)`: `venue`, `contract`,
`expiry`, `strike`, `call_put`, source and date identify each record alongside
OHLCV/OI/IV/delta. Missing expiry, terms or model fields remain unknown. An actual
dated chain query must preserve these identities rather than zip unrelated arrays.
Existing daily bars cannot stand in for NBBO or reconstruct intraday history.

Recalculate with `./scripts/native.sh python -m data_providers.jobs.history.calculate_daily_pv`
on the host. The job retains staging, validates source/date uniqueness, merges
transactionally under the maintenance writer lock and verifies every staged row.
Publication is a separate verified step. Tests cover hand-computed values,
exclusion of current volume, contract isolation, duplicates, NULL availability
and idempotent staging replay.

## DCE iron-ore 30-day settlement IV

Query `daily_indicators` for `CN:DCE:I` under
`dce_iron_american_settlement_iv_v1`. This source returns
`atm_call_iv_30d`, `atm_put_iv_30d`, and `atm_mean_iv_30d` as volatility
fractions. Each option price uses the same-session SteelHome settlement for a
leg with positive reported volume. The underlying is the settlement of that
exact futures contract. On dates absent from the SteelHome futures archive,
the method uses only Sina contracts whose original settlement and receipt
match the published bar.

The American binomial model uses zero drift for the futures price and the
most recent earlier `CGB_3M` yield as a flat continuous-rate proxy. Expiry
tenors use calendar days under ACT/365. For each expiry from 7 to 120 days, the
method selects the common traded strike closest to the actual futures
settlement within 5%. An independent trinomial lattice must reprice both legs
within half a quoted tick. The series uses a 30-day pair when available and
otherwise interpolates total variance between qualifying expiries on either
side of 30 days. The mean averages the resulting call and put IVs.

Lineage carries each option and futures settlement receipt, the expiry
evidence, the earlier yield date and receipt, the two interpolation tenors and
weights, and the repricing errors. Historical availability remains null.
[DCE iron-ore option terms](https://www.bocifco.com/newsinfo.aspx?cid=4&id=46203)
[MOF government bond curve](https://yield.chinabond.com.cn/cbweb-czb-web/czb/bzcxsmDown?locale=en_US)

## DCE iron-ore settlement IV term surface

Query `daily_indicators` for `CN:DCE:I` under
`dce_iron_american_settlement_term_surface_v1`. The ATM fields are
`atm_call_iv_{days}d`, `atm_put_iv_{days}d`, and `atm_mean_iv_{days}d`.
`mean_iv_skew_90_110_{days}d` is the difference between mean call/put IV at
90% and 110% strike-to-futures-settlement moneyness. All values are volatility
fractions.

Each eligible expiry uses the same option, futures and expiry evidence as the
30-day series. The most recent earlier curve date supplies `CGB_3M` up to
91.25 calendar days and linear yield interpolation between `CGB_3M`,
`CGB_6M` and `CGB_1Y` for longer expiries. The annual percentage is converted
to a flat continuous-rate proxy for pricing. Each skew wing uses an exact
strike or two traded strike pairs bracketing the target within five
percentage points on each side. The calculation interpolates call and put
total variance across strikes, then across eligible expiries. Both wings
use the same expiry pair. ATM uses the paired strike closest to the matching
futures settlement within 5%. Target tenors require an exact eligible expiry
or one on each side.

Lineage records strike and expiry weights, option and futures settlement
receipts, expiry evidence, and rate dates, weights and receipts. Historical
availability remains null. Session and tenor coverage is listed in the
fixed-window requirements status (local `requirements/PROVIDER_GAP_STATUS_20261114.md`).
