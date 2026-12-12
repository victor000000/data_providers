# CN daily-close port: shared brief

Goal: replace the per-day `.local/market-decNN-cn*.py` driver chain with one package job,
`data_providers/jobs/cn_daily/`, that takes an explicit CN session date. Each method family
lives in its own module. The acceptance gate is exact reproduction of the verified December 9
stages under `runtime/var/maintenance/market-catchup-cn-20261209/<lane>/normalized/stage.json`.

## Read first

- `AGENTS.md` (project rules: scope, provenance, UTC, no replay, retained receipts).
- `data_providers/jobs/cn_daily/run.py`, `exchanges.py`, `stage.py`: the shared helpers.
  `exchanges.py` already acquires and validates the dated CFFEX/CZCE/SHFE(+INE)/GFEX files.
  `exchanges.retained(folder)` returns `(note_path, raw_path, note)` for a validated lane.
  `stage.Lane` collects tuples, indexes receipts (`Lane.receipt(...)`, content-derived IDs)
  and writes the standard stage; `stage.compare(candidate, reference)` diffs two stage
  manifests in both directions, ignoring only `ingested_at`.
- The December 9 driver `.local/market-dec09-cn.py` (`lanes` dict and `step()`), which
  dispatches to the legacy scripts named in your family brief. Follow imports into
  `.local/` as needed; most of what they import is historical one-off work you must NOT port.

## Contract for your module

- Pure functions over retained receipts, parameterized by `session` (a `date`), `root`
  (the session folder, `run.session_root(home, session)`), and `release` (the parent
  release ID whose schemas and prior receipts apply). No module-level state, no dates
  hard-coded, no `import_module` of `.local` scripts, no `exec`/`runpy`.
- Keep the established folder layout and lane names so the screener's readers still work.
- Port the selection/IV algorithms faithfully: same inputs, same arithmetic, same method IDs,
  datasource tags, quality labels and column values. Reproduction must be exact.
- Any network acquisition goes in an explicit `acquire_*` function that: writes
  `request.json` before the call; never reissues a key that has a lane folder, a global claim
  under `runtime/var/locks/...`, or a published receipt for that endpoint/session; retains the
  raw bytes and `result.json` (with sha256) even on failure; and takes an injectable HTTP
  client so tests never touch the network.

## Hard rules for you

- Do NOT make any network request. Do NOT run acquisition. Do NOT write anything under
  `runtime/` except new stages inside your scratch output directory (see below). Do NOT
  publish, merge into DuckDB stores, or touch `runtime/lake`. Do NOT edit files outside your
  own module(s) and test file; if a shared helper needs a change, describe it in your report.
- To test reproduction, construct `Lane(root=<scratch dir>, name=<lane>, release=<the
  reference stage.json 'release'>)`, read December 9 inputs from the retained receipts in the
  real Dec 9 folder (read-only), write the stage into the scratch dir, then
  `stage.compare(scratch_stage_json, reference_stage_json)` must return `{}`.
  Scratch dir: `/tmp/claude-1000/-home-vic-data-providers/579ff044-b7ef-45ce-8661-84baa1a441f8/scratchpad/cn-port/<family>/`.
- Run Python through `./scripts/native.sh python ...` from `/home/vic/data_providers`.
- Add focused tests under `tests/test_cn_daily_<family>.py` that use small synthetic inputs
  (no runtime data); run them with `./scripts/native.sh python -m pytest -q tests/test_cn_daily_<family>.py`.
  Do not run the full suite.

## Report back

1. Module path(s) and public functions, with one line each.
2. For every December 9 lane in your family: the `stage.compare` result (must be `{}`), or
   the exact remaining difference and why.
3. Which legacy lanes you classified as one-off historical repair (not ported) and why.
4. Inputs your module needs for a new session that `exchanges.py` does not acquire
   (endpoints, claim directories, publication-lag rules), and whether you wrote the
   `acquire_*` function for them.
5. Anything in the legacy code that looked wrong or date-specific that you had to decide on.
