# Data-source attribution and recheck contract

The source-tag requirement applies to all providers and dataset types: underlying
PV, actual futures, options, IV, Greeks, calendars, actions, specifications,
reference metadata and private broker records. Market-data acquisition and live
execution journals retain separate ownership and access controls.

Every observation must expose a nonempty `datasource_tag`. Source identities must
include a feed/method distinction where needed; a vendor name alone does not make
two series equivalent. Original provider symbols and immutable historical keys
remain intact. New receipts preserve native request parameters, raw bytes,
SHA-256, retrieval time and the original receipt location. Native source/event
clocks and availability clocks stay separate; unknown clocks remain NULL.

`MarketData.read_tagged(dataset, ...)` supplies source attribution for every
catalogued dataset on both DuckDB and Parquet. Column projection retains its
metadata. Existing `read` and `export` schemas remain compatible. Each new release
manifest records the source column and an explicit fallback for every table.
Existing immutable Parquet files are retained rather than rewritten to repeat
already-present source fields. A legacy row without a known source is labelled
`legacy_unverified:<store>.<table>`; this is a missing-provenance marker, not an
invented provider. A recorded source without a raw receipt link stays explicitly
unlinked. The migration does not establish full historical traceability.

`venue_calendar_observations` records source-published trading schedules with
a venue or market code, local close and timezone. Each row points to a
checksum-backed envelope in `reference_source_receipts`. NYSE cash-equity
holiday notices identify closures and early closes under `XNYS`. Alpaca's
market-level `US` rows identify core equity sessions within the receipt's
requested date range. SHFE notices distinguish holiday closures, explicitly
named weekend closures and night-session suspensions. A night suspension
uses the local civil date of the evening named in the notice. The existing
`reference.calendar` continues to carry the provider's market-level session series.

`cn_equity_tradability` records confirmed prelisting and suspension dates for
venue-qualified mainland stocks. The row references the source receipt and
links the supporting receipts and session calendar in `lineage`. BaoStock
observations use the source tag `baostock_cn_stock_daily_status`. They require
the provider's explicit suspension flag on an unadjusted daily record and
retain the original response. The carried-forward price fields on these
records provide suspension evidence and are excluded from observed trade
bars. `cn_index_constituent_observations` records the constituent list on
the date printed in each official workbook. Its `index_code` is the workbook's
native index code. Both datasets keep `available_at` null where historical
publication time is unverified.

`cn_equity_distribution_observations` keeps the implemented distribution
amounts as reported per ten shares. The source retains separate cash, stock
dividend and capitalization transfer amounts, and the fiscal report date
distinguishes multiple distributions with the same ex-date. Each row links to
its original report page. The vendor's dated notices and the retrieval
timestamp describe different events. Historical `available_at` remains null.

For futures daily and futures-option settlement rows, `read_tagged` also resolves
an explicit producer receipt membership: source, dataset, day and contract ID must
all match the receipt's `native_parameters.contract_ids`. Exactly one checksum-backed
receipt must match; absent or ambiguous memberships remain unlinked. Parquet lookup
uses receipts from the same pinned release. This read-side attribution does not
change stored values, original `read` results, or unknown historical clocks.

Futures and futures-option trade bars also resolve verified archive receipts. A
multi-day archive receipt lists one contract ID and the exact matched dates in
`native_parameters.days`. CFE futures-option archive receipts can carry the
venue-qualified underlying identity in `native_parameters.underlying_contract_id`.

Native futures product specifications use the same explicit-membership rule with
`native_parameters.product_ids`, containing `venue:product_code` identities.
Matching source, dataset and day are required. Missing venues and ambiguous
receipts remain unlinked, and pinned Parquet reads use the same-release receipts.
Native futures contract membership uses the `details.native.date` as-of field;
retrieval timestamps cannot substitute for a missing native date.

`us_reference_rates` retains native annualized percentage values, effective dates,
retrieval time, original response fields and receipt references. Source event and
historical availability clocks stay NULL when absent. Independent retrieved
revisions remain separate. Ingestion does not replace pricing-model constants,
construct a discount curve, fill weekends or infer historical availability.

`us_dividend_observations` retains independent native dividend revisions with
source/receipt/raw hashes and explicit ex-dividend, declaration, record and payment
dates. Original cash per share and the provider's split-adjusted cash per current
share are separate fields; neither rewrites legacy Yahoo actions or adjusted PV.
Missing currencies and amounts remain NULL. Native dates do not imply a precise
announcement timestamp or historical availability; those clocks remain NULL.
Retrieved revisions remain separate by receipt. The provider's historical price
adjustment factor is retained as a native field, without applying it to prices.

For `us_daily`, the same unique-membership lookup uses the canonical symbol and
the producer's `native_parameters.instrument_ids`, with matching source, dataset
and day. This supports checksum-backed grouped underlying-PV responses. Historical
rows without an explicit membership retain their unlinked status.

For `us_option_contract_history`, membership requires the source, native
`session_date`, contract ID and raw response digest to match a uniquely indexed
receipt with explicit dataset/day/contract membership. The historical
`receipt_sha256` column has been used for both raw digests and indexed receipt
IDs. The SDK preserves that value. An exact receipt ID must match a checksum-backed
index entry from the same source, with consistent declared dataset, native day
and contract membership when provided. Otherwise only the explicit raw-digest
membership rule can establish linkage; unknown values stay unlinked.
Missing native session dates never fall back to retrieval time. Pinned Parquet
reads resolve against the same release's receipt index. Provider quote-list
membership does not confirm exchange listing terms or historical availability.

`iv_observations_v2` requires source and method in its primary key, alongside
instrument and date. DuckDB retains independent observations; new Parquet facts
partition by datasource and calendar month. `data_source_registry` describes the
producer/method, and `source_receipts` indexes original receipt/raw checksums.
Legacy values are copied unchanged, with missing receipt links and clocks left
unknown. New checksum-backed records can upgrade linkage without changing values.

All IV carries `consistency_tag=cross_source_inconsistent` and
`comparison_status=not_compared`. This is the user's instruction to prevent
assuming cross-source equivalence; it is not evidence that a numerical comparison
was performed or that a particular value is wrong. No cross-vendor comparison,
splicing, averaging or QC equivalence is implied. IBKR underlying 30-day IV,
Theta native contract IV, and any separately documented ATM/tenor aggregation
remain distinct methods. Screener 252 observations and QC 504 observations remain
separate coverage requirements.

Publication requires exact selected-row inclusion and whole-release verification.
A canonical merge or an attribution-capable SDK is not a completed published
migration. Operational proofs under `runtime/var/maintenance/storage-v2-*` record
which stages have actually completed. No re-download is needed for this redesign.

Theta EOD normalization retains each native contract IV and timestamp in its raw
receipt. The separately derived `thetadata_eod_atm45_v1` series uses a common
nearest-ATM call/put strike and the retained listed expiration nearest 45 days
within 30–60 days. It is a mean of vendor IV values, not a new solver result or
IBKR 30-day IV. Missing valid pairs are rejected with evidence. The normalized
underlying clock is the vendor's reported `underlying_timestamp`, converted from
America/New_York to UTC; its market-event semantics and synchronization remain
unverified. No common option quote clock or historical availability is invented.

The November 8 storage relocation changes physical storage only. Original runtime
paths, source methods, immutable keys, raw/receipt bytes, claims, published
snapshots and unknown clocks are preserved. The copy proof covers every unique
regular file with SHA-256 and byte comparison, plus metadata, symlinks and
hardlink topology. Cutover additionally requires unchanged final synchronization,
read-only database opens, source-tagged reads from DuckDB and pinned Parquet,
and whole verification of the existing release. These checks add zero market
observations and do not establish missing252/two-calendar-year coverage.
