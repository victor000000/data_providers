# Operations and recovery

Run commands on the host from `/home/vic/data_providers` through `scripts/native.sh`
with the private native interpreter. [Native setup](NATIVE.md) covers paths and networking. This guide
locates live evidence; it deliberately does not freeze changing counters or PIDs.

## Status and recovery authority

This guide combines stable recovery rules with dated installation-specific run
notes. A section calling a worker active records its historical observation,
not current process ownership. The consumer-monitor entries below are historical;
its saved files do not authorize recreating a stopped/deleted monitor. Determine
current owners from actual processes, kernel locks, immutable receipts and the
latest scoped human instruction. No worker was probed or restarted for the
November 7 documentation audit.

## Provider storage handoff

The operator confirmed that `S:\ProviderStorage\data-providers.vhdx` is live on
the 6 TB Seagate and released the temporary maintenance HOLD. From the normal
project account, the operator read all four financial DuckDB databases, verified
a published Parquet file against its manifest checksum, and listed the datasets
with `scripts/native.sh data-providers datasets`. The runtime is available at
`/srv/provider-storage/runtime` and `/home/vic/data_providers/runtime`.

The installed Windows task passed its scheduled test. It attaches the S: VHD
with administrator rights, then invokes the existing desktop storage task under
the ordinary account for the WSL mount, monitor and live readback. On November 30,
Windows moved Ubuntu to `S:\WSL\Ubuntu\ext4.vhdx` and booted the original user
from that image. After the restart, all four financial DuckDB databases returned
rows, the published Parquet checksum matched, and the datasets command succeeded.
The ThetaData recovery timer resumed before the verified C: image was removed.

The November 30 outage began when WSL's backing SCSI disk went offline and ext4
returned I/O errors. Windows still saw the healthy volume, and the earlier guard
and monitor reported ready from cached mount and free-space observations. The
operator placed the temporary HOLD during recovery. The native and Theta
launchers check for `.local/storage-migration-20261108/HOLD.json` before invoking
the guard.

On November 29, 2026, the PC migration operator reported that the source image
and a full reread of `S:\ProviderStorage\data-providers.vhdx` on `Seagate6TB` matched.
The image was 975,733,522,432 bytes with SHA-256
`8E10F111F5D08B424C76EE37E4696008F0820BAAE136C80C2B454B6EEAC33924`.
That day both the desktop and systemd mount namespaces read all four DuckDB
databases and a checksummed Parquet partition of release
`20261123T070022Z_aedadc4d`. The operator updated the installed mount-unit
description, confirmed the mount stayed active, and removed the verified original
on F:.
The November 29 guard passed its 22 capacity and mount test cases at SHA-256
`8ddf114b02b4ca7a6f19c9030c6a96db0e42ce25442e6e4e0b23c52da97d4f2d`.

The November 30 guard requires the actual backing disk to report `running` and
reads the release pointer on that same device using direct I/O. A failed check
returns 75. The Linux monitor copies the Windows capacity observation from
the Windows path named in `.local/provider-storage/windows-source` to
`.local/provider-storage/windows-space.env`. [Mount identity, read probe and capacity limits](NATIVE.md#external-provider-runtime)

The operator installed the reviewed Linux monitor at
`/usr/local/sbin/provider-storage-monitor`. It uses the guard's exit status
and its ext4 free-byte count.
On probe failure it publishes `ready:false` and records the error in
`.local/provider-storage/last-check.out`. A zero free-byte count can mean that
the guard could not measure capacity. [Project monitor](../scripts/provider-storage-monitor.sh)

The operator updated the guard to use `findmnt -r` for unpadded `MAJ:MIN`
output and updated the fixture to reproduce the host's padding. All 17 tests
passed, and the guard passed against the protected mounted image. In the
fixtures, an offline SCSI state, metadata or data I/O errors, short reads and
timeouts withheld admission despite healthy cached observations. The project
monitor replaced an earlier ready result when the probe or capacity check
failed. A separate ext4 check after journal replay on the disposable overlay
found no remaining errors.

Run the storage-only checks from the project root. The test copies the active
scripts to a temporary directory and supplies simulated SCSI, filesystem and
Windows observations, including metadata and data I/O errors.

```bash
bash -n scripts/provider-storage-guard.sh
bash -n scripts/provider-storage-monitor.sh
python3 tests/ops/test_provider_storage_guard.py
```

## Inspect before starting work

1. Read [AGENTS.md](../AGENTS.md) and the active market scope (local `requirements/MARKET_DATA_SCOPE_20261019.json`).
2. Inspect current status, checkpoint, raw receipts, processes and locks. Preserve
   a healthy downloader and its finalizer; do not start an overlapping broad run.
3. Compare request, staged-row and verified-delivery counters with the previous
   check. An empty/refused completed request is not a downloaded observation.
4. Check source/access evidence before retrying failures. Reuse successful caches;
   do not repeatedly request unchanged entitlement refusals or buy subscriptions.
5. Record UTC evidence and report user-facing progress in Asia/Shanghai.

The periodic Theta recovery watchdog checks TCP liveness only. Its success is
not MDDS readiness, authentication or permission to resume history. Do not add
MDDS status or market requests to the watchdog: those would repeatedly touch an
upstream session while a source recovery is held. Its helper refuses local
startup fallback for an unavailable remote, custom-port or invalid endpoint.

| Evidence under `runtime/` | Purpose |
| --- | --- |
| `var/maintenance/consumer-monitor/status.json` | Historical reconciliation only; a retained file is not an active monitor |
| `var/maintenance/consumer-monitor/check-*.json` | Historical progress comparisons; do not recreate the monitor from these paths |
| `var/maintenance/iv-ten-year-20261019/status.json` | Frozen-universe frontier, request/staged counters and run state |
| `var/maintenance/iv-ten-year-20261019/delivery-*.json` | New canonical rows and exact verified release receipts |
| `var/maintenance/broker-recovery/latest.json` | Bounded TWS/Futu readiness, watcher decision and last resume |
| `var/maintenance/broker-recovery/events.jsonl` | Readiness/recovery history |
| `var/maintenance/trading-inputs/latest.json` | Last authoritative trading-folder scan; not proof of freshness today |
| `var/maintenance/<run-id>/result.json`, `summary.json` | Supervisor step outcomes and publication outcome |
| `lake/CURRENT`, `lake/snapshots/<release>/manifest.json` | Published release pointer and immutable content manifest |

Useful inspection (not acquisition):

```bash
cat runtime/var/maintenance/broker-recovery/latest.json
cat runtime/var/maintenance/iv-ten-year-20261019/status.json
ps -eo pid,etime,args
tail -n 20 .local/resume-ten-year-iv.log
./scripts/native.sh data-providers lake verify
```

The IV status embeds a large publication manifest; select needed fields with
Python rather than dumping it into every progress report. `.local` recovery
scripts are installation-specific tools, not packaged CLI commands.

## Frozen ten-year underlying IV run

The historically recorded run uses `.local/resume-ten-year-iv.py`, its same-named log, frozen
`universe.json`, retained request/raw caches and `staging.duckdb` under the IV
maintenance folder. It acquires `worker.lock`, resumes the saved symbol frontier,
validates identity, preserves cumulative counters and invokes the existing merge/
publication finalizer. Earlier failed windows behind the frontier remain separate
coverage gaps. Four damaged-cache keys are recorded in `damaged-cache-20261021.json`;
they are not silently refetched or declared repaired by a successful publication.

Never rerun the original broad script over newly calculated date windows.
Never splice this broker underlying30-day series into QC option-derived ATM IV.
The original 4,602-symbol attempt pass is complete. Selected failed-window retries
use `.local/retry-failed-iv-windows-20261022.py` and the separate
`iv-ten-year-20261019/retry-failed-20261022/` status, immutable queue and ledger.
Every existing ledger key is skipped, including failed and uncertain attempts.
Inspect the historical-timeout diagnosis (local `requirements/IV_HISTORICAL_TIMEOUT_DEBUG_20261022.json`)
before recovery. API readiness alone does not prove historical transfer health.
Scheduled maintenance must diagnose stalled transfers and apply bounded fixes;
preserve a healthy worker and never cycle unchanged failures blindly.
The October 22 gap diagnosis (local `requirements/IV_GAP_DIAGNOSIS_AND_DELIVERY_20261022.json`)
separates proven pre-source periods from unresolved service responses. Error 162
is a general HMDS message; use its text to distinguish permission refusals,
timeouts, cancellations and no-data responses. Reclassification never clears an
existing request ledger. New October 19–21 intervals are tracked separately under
`runtime/var/maintenance/iv-gap-debug-20261022/recent*/status.json`; the recovery
controller and monitor recognize these workers without restarting the old pass.
See acquisition requirement (local `requirements/TEN_YEAR_IV_ACQUISITION_20261019.md`)
and damaged-cache recovery (local `requirements/IV_DAMAGED_CACHE_RECOVERY_20261021.json`).

## Automatic broker recovery

`.local/watch-broker-recovery.py` checks TWS/Gateway and Futu readiness every 60s.
Its exclusive `broker-recovery/watcher.lock` prevents duplicate watchers. A
300-second launch cooldown, IV worker lock, writer lock, frozen frontier and stage
count guard a resume. Successful/empty/refusal caches are retained; failed receipts
are archived before a checkpoint resume.

It only resumes the recognized three-transport-failure `stopped_error` state.
It leaves healthy running/publishing jobs untouched. TWS probes use read-only
server time with `StartupFetch(0)`; Futu uses global READY/login state. Neither
probe makes historical or quote requests. Futu readiness alone does not trigger
market acquisition. API availability and upstream historical transfer are distinct:
IBKR1100/1102 and actual completed receipts must be assessed together.

If no watcher owns its lock, launch it in the native environment:

```bash
./scripts/native.sh python -u .local/watch-broker-recovery.py >> .local/watch-broker-recovery.log 2>&1 &
```

The general maintenance heartbeat checks the watcher and restarts it if absent.
A host restart does not restart detached watcher/download jobs automatically.
If a restart leaves stale `running`/`publishing` status, audit processes, kernel
locks, stage counts, raw receipts and the last finalizer before reconciling state.
Do not reset status just to satisfy the resume condition. Lock files are persistent;
kernel lock ownership, not file existence, determines whether work is active.

## Other completed and bounded work

- The original Massive US run `catalog_us_20261017T102145Z` has completed its
  553-contract priority queue. Inspect `priority-result.json`, `priority-handoff.json`,
  `priority-queue.json`, `prices.json` and `.local/futures-priority.log`; older broad
  logs and pending queue entries can be stale. Do not restart it. Any authorized
  failed/unfinished selection uses that run's frozen windows and `--prices-only
  --priority-roots`, not a duplicate catalog discovery.
- EWZ's October 19 capture/consumer acceptance is completed. It is a bounded historical
  snapshot, not a continuously live feed. See the exact-leg handoff (local `requirements/EWZ_PROPOSED_EXACT_LEG_LOOKUP_20261019.md`).
- CN's October 20 afternoon exact-contract snapshot is completed. Do not automatically
  repeat it. Strict realtime acceptance remains blocked by delay/book-clock evidence
  and skew failures. Progress (local `requirements/CN_REALTIME_PNL_PROGRESS_20261020.json`)
  and `cn-held-source-20261020/latest.json` locate the durable packet.
- `.local/check-cn-native-publication-20261020.py` checks exact canonical content
  against a verified publication without requesting another market capture.
- Completed Alpaca 292-bar and 74-calendar deliveries retain their separate evidence;
  neither metadata nor a calendar resolves QC method/availability blockers.

## Publication and status reporting

The existing finalizer owns normal IV publication. Preserve its staging and locks.
After a stopped run, `.local/publish-retained-iv.py` can reuse the same merge/publish
function offline, holding the worker lock and preserving the download frontier.
Do not run it alongside an active worker. A newly built release is not reported as
verified until its receipt says verification passed. See [Architecture](ARCHITECTURE.md).

Report completed attempts, nonempty rows, staged/unpublished rows and verified
published rows separately. Include measured interval, worker and upstream health,
latest verified release, new deliveries, explicit blockers and new requirements.
State when no data was delivered or progress stopped. ETA is conditional on recent
pace and connectivity; an attempt-pass ETA is not a promise of complete valid
coverage. Consumer regression checks are not validated baseline performance.

### Continuous option publication

Full-period acquisition must not gate incremental delivery. The October 29 pack
pipeline keeps downloads, ten-session normalization, serial exact merges and
publication independent. Its incremental coordinator is
`.local/publish-qc-fullperiod-1m-incremental-20261029.py`; inspect
`qc-fullperiod-1m-delivery-20261029/publication-status.json` and the actual PID.
The coordinator retains the verified pack frontier, caches checks against an
unchanged immutable release, and uses daily bidirectional exact comparisons.
It reuses existing verified snapshots and coalesces an additional snapshot when
at least 10M merged rows remain unverified after 15 minutes. Completion flushes
the remaining backlog. This is a publication policy, never a download retry.

Before requesting that snapshot, the coordinator freezes the already-staged pack
list in `next-merge-publication-watermark.json` and lets the serial merger reach
that boundary. New downloads and later normalization packs do not move the target.
This prevents repeated snapshots from taking the writer lock while a large ready
merge backlog remains. The watermark is archived with its successful release;
it is independent of full-period acquisition completion.

The October 29 user-directed unblock recovery records a read-only publisher
checkpoint under `publication-merge-priority-20261029/`: every prepared file is
retained and hashed, source merges remain committed, and CURRENT is unchanged.
The affected batch022 finalizer now waits for exact inclusion in a coalesced
release instead of starting its own snapshot. A bounded publication gate holds
only `lake/publish.lock`, allowing the canonical writer to drain the 107 completed
normalization packs. Inspect `gate-status.json` and the actual merger before any
recovery. It releases on the target boundary, merger failure or deadline; never
remove its lock file. The coordinator's blocking publication is gated by the same
ready-pack target, so it cannot take the writer while that target is incomplete.

Daily partition reuse can follow immutable release ancestry when an older process
has replaced the daily layout with yearly files. Reused files still need matching
source fingerprints, schema and current file checksums. This avoids repeating a
year-to-day conversion while preserving the pinned release model.

A queued coalescing publisher can pass `reuse_if_current_changed=<prior release>`
to `lake.publish`. After acquiring the usual locks, it returns an existing
advanced release instead of creating another snapshot. Private publication does
not reuse a public-only release. The caller must still verify that release and
prove exact selected-stage inclusion; a changed CURRENT alone is not delivery.
The full-period coordinator uses this to avoid a duplicate build behind another
active publisher. Default publication behavior remains unchanged.

For the seven remaining current-tail IBKR keys, a serial expiry handoff may wait
under `last7-watch-rearm.lock` while the existing six-hour watcher remains healthy.
It makes no API calls. Only after that watcher exits with its bounded-expiry state
does it check the old PID, exclusive watcher lock, unchanged 4,447-key frontier,
frozen queue hash, seven absent receipt keys and 22,031-row retained stage. It
archives the expired watch receipt before starting one replacement watcher. Any
dispatched recovery, changed frontier or different lock owner cancels rearming.
Inspect `last7-watch-rearm-status.json` before starting another handoff.

`lake.publish(..., wait_for_writer=True)` queues on the same kernel writer and
publication locks instead of repeatedly missing a short idle interval. The
default remains fail-fast. Only one publisher owns those locks; a queued process
does not justify restarting an active publisher. Quote and intraday Greek tables
now use immutable UTC-day partitions, with source fingerprints grouped in one
pass. Each changed partition still passes schema, fingerprint and exact multiset
validation before atomic release visibility. Unchanged days retain their original
files; the manifest remains compatible with existing pinned readers.

Lake readers use a private temporary spill directory for each DuckDB connection.
Concurrent in-memory readers must not share the working directory's default
`.tmp`: one reader's cleanup can remove another reader's active blocks. A scratch
I/O failure does not justify reacquiring source data. Preserve the failed status,
retain the verified pack frontier, and resume offline comparisons with isolated
scratch storage. Never delete a shared temporary directory while readers are active.

The one-time queued backlog publication records progress under
`qc-fullperiod-1m-publication-repair-20261029/`. Its successful whole-release proof
does not replace the individual pack inclusion proofs. Do not repeat it after
completion. An old coordinator may be replaced only at an audited idle boundary,
with no database/Parquet handles or writer/publication lock, preserving its
verified frontier and all receipts. Never interrupt a snapshot in progress.

Consumer chats are inspected read-only. Do not send messages without direct human
authorization. Provider reconciliation retains source paths and hashes. Risk,
calibration, premium/delta/gamma rankings and strategy scenarios remain consumer-owned.

## Dated Schwab export snapshots

`broker_snapshot_receipts` and `broker_snapshot_positions` are private SDK datasets
for retained PositionStatement CSVs. Their receipt hash and account identify an
immutable snapshot; repeated imports do not advance its source observation time.
`source_local_clock` is the header's wall-clock label, **not UTC**. Without an
explicit source timezone, `source_timezone` and `source_event_utc` remain null.
`ingested_at` records receipt processing separately. These imports currently cover
parsed nonzero option rows: `complete_account` is unknown and
`omitted_means_flat` is false. Neither missing contracts nor an empty parsed list
prove flat positions.

The CSV loader no longer appends these exports to legacy `broker_positions`
using import time as `as_of`. Existing legacy rows remain historical evidence;
that field does not certify the export's valuation/observation time. Join the new
receipt and position datasets by `receipt_sha256` and `account` for dated export
reads. Do not infer missing executions from snapshot differences.

IBKR gateway captures use the private receipt source `ibkr_tws_positions`. Its JSON preserves every returned position, including cash and zero balances. The keyed position tables contain nonzero options with complete contract terms.

Fill-minute maintenance merges the `option_minutes` and `underlying_minutes`
tables from retained `staging/alpaca.duckdb` before publication. The bounded
`jobs.data_ops.merge_fill_minutes` step holds the writer lock (or inherits the
maintenance supervisor's lock), refuses same-key value conflicts, verifies exact
inclusion, and retains the stage as acquisition evidence. It never merges an
active IV stage or starts a download. A successful downloader alone is not proof
that minute bars reached the published release.

## Local Options Workspace controls (v0.0.3)

The consumer webpage at `http://localhost:8765` calls `data_providers.web_ops` for
allowlisted plan previews, detached native execution and status. It does not own a
second data store. Default update scope is US + CN + trading logs; all market
updates retain the maintenance supervisor's mounted-export scan and trade-log steps.
No broad update is started simply by viewing the page.

Receipts and private worker output live under `runtime/var/maintenance/web-control/`.
`job.lock` serializes web updates and `health.lock` serializes bounded source checks;
the worker inherits its lock across the web-server lifetime. Existing acquisition,
writer and publication locks block overlapping updates. Failed/interrupted work is
shown without automatic retry; inspect canonical supervisor receipts before resuming.
`maintenance.execute(progress=...)` optionally publishes step boundaries to the web
receipt; ordinary CLI callers are unchanged. Successful updates call the existing
verified publication path; failed steps never trigger publication.

Source checks distinguish transport, endpoint access and quote freshness. Public
HTTP reachability does not certify live data. OPRA denials retain their original
check time for a 15-minute cooldown. The app polls saved status every five seconds
and optionally requests checks every 60 seconds while visible. Actual source event
times remain with contract quotes. Focused tests are `tests/test_web_ops.py`,
`test_web_health.py`, `test_web_runner.py` and `test_maintenance.py`; they use isolated
temporary runtimes and do not execute a real download cycle.

## Theta request receipt safety

`HistoryClient.request` reuses every existing receipt key, including failed,
invalid and in-flight attempts. The compatibility `retry` argument cannot bypass
this rule. It writes and fsyncs an in-flight receipt before HTTP and rechecks the
receipt after acquiring the shared Theta history lock. Interrupted requests stay
uncertain; do not delete receipts to retry. Successful raw caches still require
hash verification. This guard applies within the supplied receipt folder; callers
must also audit other folders and overlapping date ranges before scheduling new
requests. It does not establish a global semantic request registry.

## Theta queued admission freeze (2026-10-31)

Bounded recovery workers must stop new admission on the first unsuccessful
response or transport exception, while allowing previously admitted calls to
drain. `HistoryClient.request(..., admit=callback)` invokes the optional callback
after acquiring an account slot and checking retained receipts/global claims,
but before reserving a new key. The worker callback checks its stop event under
the same mutex used to set that event. Raising `HistoryAdmissionStopped` leaves
the queued key unclaimed, writes no receipt and sends no HTTP request. Cached
receipts remain readable after a freeze. The callback is opt-in and existing
callers retain their API behavior.

Admission precedes pacing and HTTP; a call admitted before the freeze is already
in flight for this policy and may subsequently finish. This does not cancel
sockets or prove network durability. Preserve failed/uncertain receipts and keep
cumulative failure counts when successful in-flight calls drain. A stable idle
CONNECTED status alone is insufficient evidence after recurring upstream stalls.

### Idle MDDS sessions and scoped diagnostics

An absent idle relay is not itself an unsuccessful history response or proof
that the terminal needs restarting. Inspection of the installed `202610303.jar`
on November 8 found that `ChannelProvider.checkConnectivityState` invokes
`ManagedChannel.getState(true)`. The MDDS status handler can request a connection
and probe session validity; it is not a purely passive observation. Do not poll
that endpoint as a heartbeat or cycle it after unchanged failures.

The November 8 human-authorized diagnostic consumed one recorded system call
under the recovery and history locks. It returned CONNECTED and opened a
Java-owned LA relay that subsequently disappeared while idle without a new
terminal error. A separately audited, required untouched request then returned
data on an actual Java LA flow, permitting the bounded remaining queue. No
terminal restart, route change or protected-key replay was needed. This does not
identify the original upstream-close cause or prove future network durability.

Evidence is under `theta-local-session-debug-20261108/` and
`theta-depth-priority252-untouched555-history-20261108/`. Preserve the original
36 outcomes, including four failed keys. Fresh admission still requires semantic
absence, source identities, native response validation and first-failure freeze;
a new folder or an idle status response alone never clears an existing refusal.

### Scoped terminal quote-quality handling

The November 5 `theta-broad-nov04-history-batch002-r3` worker distinguishes a
verified HTTP 200 response whose nearest listed call/put pair has unusable quote
fields from a transport or integrity failure. The optional classifier in
`.local/theta_terminal_quote_quality_20261105.py` independently checks the receipt,
raw hashes, exact single-day identity, retained listing hashes, expiry, consistent
underlying price and both nearest-strike legs before classifying nonpositive bids,
crossed quotes or unusable native IV. Missing legs/dates, duplicate contracts,
nonfinite fields, uncertain metadata and unclassified errors still freeze admission.

A classified rejection writes a separate terminal receipt proof, accepts zero
observations and never authorizes replay. Other untouched requests may continue
within the existing four shared slots. Staging revalidates every response and
accounts for accepted, terminal-empty and quote-quality outcomes separately; only
accepted values enter the canonical observations and publication. Cold-start
quality evidence is explicitly a rejected outcome, not a successful IV selection.

The scoped test and script pins are in
`runtime/var/maintenance/theta-broad-nov04-history-batch002-r3-range-preparation-20261105/quality-policy-test-proof.json`.
These offline tests do not establish live activation or delivery; inspect that
batch's status, independent staging proof and publication proof. Earlier workers
and failed receipts retain their original behavior and evidence.

## November 5 Theta continuation

The approved Mihomo credential-cache maintenance completed between the September
23 and September 22 batches. The source worker exited and all 4,357 final
receipts were checked before the existing admission/history gates were held.
The provider did not restart the terminal or replay protected keys. Admission
was released only after network health, the new configuration pin, and queued
script/test manifests were reconciled. The September 22 untouched cold request
then returned data with verified raw hashes and an actual Java LA flow.

Evidence is under `theta-proxy-maintenance-boundary-20261105/`, especially
`coordinator-ready.json`, `queue-pin-reconciliation.json`, `status.json`, and
`post-maintenance-source-proof.json`. The expected configuration SHA256 is now
`c7ab333a47cac8318c32e1edba26635d5460725a307e28681bbf6021cd42daab`.
The only semantic configuration change was `etag-support: false`; historical
pins, scripts and test reports remain in `pin-migration-before/`. Do not change
old acquisition receipts to reflect this later maintenance.

Two request-free waiting coordinators were replaced with preserved predecessor
checks. Their current evidence paths are
`theta-sep23-to-sep22-handoff-etag-20261105/status.json` and
`theta-after-expirations-etag-continuation-20261105/status.json`; their services
use the corresponding `data-provider-theta-sep23-to-sep22-etag-20261105` and
`data-provider-theta-after-expirations-etag-20261105` names. The old coordinator
folders retain `maintenance-supersession-20261105.json`; an old waiting status
is not a live owner. September 22-to-21 and the expiration metadata recovery
controller retain their existing names below. Inspect actual PIDs before action.

The original September 25 pass stopped at 08:39 Shanghai after four retained
HTTP 503 responses (`Network closed for unknown reason`). Its 1,608 accepted
observations were verified in release `20261105T003929Z_8924bc5b`. The separate
`theta-native-iv-sep25r1-20261105` batch contains only the 2,280 untouched keys;
its one-use IXC cold request succeeded and four-slot acquisition resumed at
08:48. Preserve both batch folders and all four failed keys. Recovery accounting
and global-audit exception reconciliation are retained in the original batch.

The earlier recovery queue owners were `data-provider-theta-sep25r1-to-sep24-20261105`,
`data-provider-theta-after-sep24-recovery-20261105`,
`data-provider-theta-expiration-metadata-recovery-20261105`, and
`data-provider-theta-after-expirations-recovery-20261105`. Inspect their actual
PIDs and status before intervention. Metadata recovery records its controller
state in `theta-expiration-metadata-20261105/handoff-recovery-status.json`;
the original stopped `handoff-status.json` remains historical evidence. These
controllers retain immediate-predecessor verification and fresh admission gates.
The September 25 combined audit requires disjoint original/continuation keys,
complete original-plan accounting, unchanged failed receipts, and exact combined
publication before advancing to September 24. Failed outcomes remain coverage gaps.

The native daily chain resumed from the verified September 30 delivery. Its
prepared order and calendar evidence are recorded in
`runtime/var/maintenance/continuation-20261105/queue-evidence.json`. Inspect the
actual `data-provider-theta-*` user services and each batch's `status.json`,
`completion-status.json`, independent selection audit and publication proof.
Queued handoffs require exact immediate-predecessor delivery and fresh semantic
receipt checks; a queued service is not evidence of active source downloads.

The separate `data-provider-theta-expiration-metadata-20261105` service waits for
September 21's verified delivery before auditing and acquiring historical expiry
inventory. Its state is under `theta-expiration-metadata-20261105/`; preparation
and isolated tests are under `theta-expiration-metadata-audit-20261105/` and
`theta-expiration-metadata-tests-20261105/`. It retains one-use cold-start evidence,
uses the same four account-wide slots, stops on first failure, and verifies every
returned root/date and raw hash. Successful inventory is saved separately as
`verified-expiration-inventory.json`; it adds no canonical IV observations and
does not establish historical-session availability. Never restart this batch to
replay a failed or uncertain metadata key. Earlier daily acquisition still needs
its own frozen plan, overlap audit and source admission after metadata recovery.

`data-provider-theta-after-expirations-20261105` waits for that verified inventory,
then prepares September 18, 17, 16, 15 and 14 candidates and activates their serial
predecessor-gated handoffs. Its state and prepared-script hashes are under
`theta-after-expirations-continuation-20261105/`. The candidate builder rechecks
every metadata receipt/raw hash, complete plan accounting and open-session
calendar evidence. Exact-day listing evidence takes precedence, including an
exact inventory with no eligible expiry. These candidate lists remain separate
from frozen allocations; creating them sends no source requests.


## Read-only troubleshooting sequence

| Symptom | Inspect before any source request |
| --- | --- |
| No release / absent store | Effective home, selected backend and whether publication exists; reads never initialize |
| Table missing in a pinned release | Its manifest/catalog and private/public setting; do not silently fall back to live stores |
| Empty filtered selection | Actual catalog symbol/time fields, source spelling and date bounds; empty is not a connectivity diagnosis |
| Ready flag surprises | qualification=daily_presence, explicit sessions, source/method filters and provisional live-store status |
| HTTP 503 | Dataset availability, current writer and retained failure evidence; no blind download retry |
| Port already in use | Existing listener ownership; choose a free port rather than stop another application |
| Release verification fails | Exact retained manifest/files and previous good pinned release; preserve failure evidence |
| Clean setup fails | Python/uv availability and lock/platform diagnostics; do not borrow a consumer environment |

General docs do not authorize lifecycle changes. Follow the exact existing owner's
checkpoint/recovery procedure when a bounded intervention is actually required.

### Wide source-receipt publication buffers

Native contract inventories can put millions of contract IDs into relatively few
`source_receipts.native_parameters` JSON values. A low receipt row count therefore
does not establish a small memory requirement. Receipt Parquet writers use 2,048
rows per group, while other tables retain their existing group size. Exact receipt
comparison divides work into 16 sets by receipt-ID hash and compares the full row
multisets in both directions within every set. Hashes assign work; they do not
replace exact comparison or raw/receipt checksum verification. NULLs, changed IDs,
extra rows and duplicate multiplicity remain part of validation.

During `daily_indicators` publication, exact comparison groups nearby observed
dates with up to 250,000 rows per side per batch. A single date above that budget
has its own comparison. Date bounds include both source and Parquet dates, and
NULL dates keep a separate group. The November 15 benchmark compared 1,536,417
rows from a retained partition under the 1 GB setting and measured 34.9 seconds
for daily groups and 15.3 seconds for larger groups. Both comparisons were exact,
and the larger groups detected a deliberately changed value in the isolated test.
[Benchmark](/home/vic/data_providers/runtime/var/maintenance/cn-baostock-share-volume-historical-wave01-20261115/exact-publication-batch-benchmark.json)

The default connection memory limit and immutable release/CURRENT protocol remain
unchanged. A failed publication retains its incomplete snapshot and previous
CURRENT. Repairing serialization does not require a provider request, another
normalization pass or another canonical merge. Inspect the existing stage, full
merge proof, publisher PID and locks before an explicitly owned publication
recovery. The November 8 case is recorded under
`receipt-wide-json-buffer-fix-20261108/` and
`theta-priority252-successor-next30-retained-contract-delivery-20261108/`.

An operator can explicitly budget receipt-index publication through
`publish(..., receipt_memory_limit='4GB')` or the selected storage home's
`lake/publication-settings.json` containing `{"receipt_memory_limit":"4GB"}`.
Other tables retain the standard limit, which is restored after receipt work.
The default remains unchanged when neither setting is supplied. Validate available
host RAM before opting in; this project's November 8 setting followed a check for
more than 10 GiB available. Snapshot verification uses the storage home's
configured budget for the receipt-index partitions. An explicit call parameter
applies to that publish call. Other reader operations use their own budgets.

Full membership audits materialize matching source/raw-hash receipt candidates,
then the declared dataset and native day, before expanding contract-ID arrays.
This avoids expanding unrelated native inventories. The full selected row count
and unique receipt membership still require verification; SDK sampling alone is
insufficient. See `.local/theta_receipt_membership_slice_20261108.py` and its four
hermetic checks. A completed snapshot whose post-check failed is adopted with
fresh whole/selected verification rather than republished.

### IBKR explicit historical no-data responses

The November 8 near-252 continuation distinguishes a checksum-backed empty JSON
array accompanied only by the exact native error 162 `HMDS query returned no data`
for the requested SMART symbol and `Option_Implied_Volatility` from access, pacing,
connectivity, contract and parsing failures. The strict classifier lives in
`.local/ibkr_required_session_empty_v2_20261108.py`; its nine hermetic cases are
under `ibkr-near252-untouched497-preparation-20261108/`. Such an outcome accepts
zero IV rows and permanently protects the key. It does not establish listing
history, a vendor-wide outage or permission to retry. All other unsuccessful or
uncertain outcomes freeze admission and drain already admitted requests.

The original AAPL April 6 receipt/status remains unchanged. The separately owned
continuation contains only 497 audited absent original keys, after exact delivery
of the 14 successful parent observations and reconciliation of checksum-pinned
planning projections. Its status is
`ibkr-near252-untouched497-owner-20261108/status.json`; preserve its actual worker
and the existing 120-per-600-second budget with at most two outstanding requests.

### November 8 SSD cutover ownership

Provider tasks are held by `.local/storage-migration-20261108/HOLD.json` while
the complete runtime is copied and verified. This project owns the remaining
cutover, persistence, verification and source resumption, following the explicit
cross-chat handoff. Inspect the actual copy/verify/cutover services, proof files,
and mounts; never infer completion from a cached status or Windows exit code.
The original internal runtime remains a rollback copy until post-bind database,
both-backend provenance, and whole-release readbacks pass. Only then is that
verified physical duplicate eligible for reclamation.

The paused next64 metadata parent has1689 protected receipts and2087 untouched
keys. Resume through a new scoped child after fresh global semantic/claim/stage
and source admission checks. Preserve the original parent and its last status.
Never restart its3776-key acquisition or the stopped supervisors. The native
recovery timer and hourly automation stay paused until verified cutover.

The cutover completed on November 8 at07:34UTC. The full byte/SHA comparison,
zero-difference final synchronization, four database opens, both source-tagged SDK
backends and whole3678-partition release verification passed. Windows attach-task
execution then passed after a fail-closed control-response fix; the verified old
internal duplicate was reclaimed. See
`docs/requirements/STORAGE_MIGRATION_VERIFIED_RESUMPTION_20261108.json` and
`.local/storage-migration-20261108/migration-completion-proof.json`.
The earlier main-ledger migration-paused checkpoint is historical and superseded
by those proofs. Hourly automation and the guarded recovery timer are active.

The new metadata child completed2087requests without failure and joined the1689
retained parent receipts. The separate next64 EOD owner and the corrected
IBKR624-only continuation own acquisition; inspect their current PIDs/statuses.
The original IBKR756-percent quality failure remains protected and accepts zero
rows. Future exact-day finite zero/>=5 native IV bars have separately tested
terminal quality accounting with zero accepted IV; all other errors still freeze
admission. Original receipts/statuses were not reclassified or replayed.
