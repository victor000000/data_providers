# Shared data providers

Provider adapters, ingestion, schemas, maintenance and verified delivery for
`dte_21_screener`, `qc_work` and other consumers. Strategies, screens, portfolio
risk and execution belong to those applications.

Active acquisition covers **US and mainland CN underlying price/volume and listed
options**, including actual futures contracts. Supporting calendars, corporate
actions and contract specifications are included. Other listing markets are out
of scope. Independent broker execution/journal maintenance remains authorized.

## Software and evidence status

The working release is **0.2.0.dev0**. Daily readiness assessment is implemented;
workflow migration, proof-bound delivery handoffs and effective-dated reference
qualification are proposals in [the v0.2 design](docs/V02_DESIGN.md). Software
version and a data-lake release identifier are different contracts.

## Try a clean checkout

Use Linux or WSL with Git, Make and [uv](https://docs.astral.sh/uv/).
CI uses uv 0.12.19. Setup needs package access or a populated cache.
It selects Python 3.14 and installs locked dependencies in `.venv-native/`.

```bash
git clone https://github.com/victor000000/data_providers.git
cd data_providers
make setup
make datasets
./scripts/native.sh python -c 'from data_providers import MarketData; print("us_daily" in MarketData().datasets())'
```

Expect a JSON list of public dataset names and then `True`. Both examples
read the catalog without creating a warehouse. A dataset name says nothing
about available rows. Credentials, broker exports and market data are separate
from the software. See [evidence access](docs/EVIDENCE.md).

No configuration is needed for these examples. To select a separate sandbox,
set `export DATA_PROVIDERS_HOME="$PWD/.tmp/sandbox"` before starting a command.
The wrapper otherwise selects this checkout's `runtime/`, even with a configured
storage home. See [configuration precedence](docs/CONFIGURATION.md) and
[the sample TOML](config.example.toml). Keep local settings in ignored
`config.local.toml`.

Run `make docs-check`, `make test`, `make build` and then `make wheel-check`.
See [development](docs/DEVELOPMENT.md#ci-and-release-review) for hosted checks
and [setup troubleshooting](docs/NATIVE.md#setup-troubleshooting) for failures.

## Start here

| Task | Guide |
| --- | --- |
| Native Python setup, runtime paths and broker networking | [Native environment](docs/NATIVE.md) |
| Inspect progress, recover interrupted work, locate receipts | [Operations](docs/OPERATIONS.md) |
| Plan maintenance or refresh trading logs | [Maintenance](docs/MAINTENANCE.md) |
| Read, pin, export or serve data | [Data access](docs/DATA_ACCESS.md) |
| Understand stores, publication and ownership | [Architecture](docs/ARCHITECTURE.md) |
| Develop and validate changes | [Development](docs/DEVELOPMENT.md) |
| Find current requirements and preserved evidence | [Evidence access](docs/EVIDENCE.md) |
| Take over the project and prepare a durable handoff | [Handover](docs/HANDOVER.md) |
| Look up configuration, commands and all datasets | [Configuration](docs/CONFIGURATION.md), [CLI](docs/CLI_REFERENCE.md), [Datasets](docs/DATASETS.md) |
| Browse all documentation | [Documentation index](docs/README.md) |

## Existing installation

From `/home/vic/data_providers`, inspect the native environment and available datasets
without starting downloads:

```bash
./scripts/native.sh data-providers datasets
./scripts/native.sh data-providers maintain --scope trades
```

If the environment needs installation or reconciliation, follow
[native setup](docs/NATIVE.md) and run `make setup`. Inspect active workers and
checkpoints in [Operations](docs/OPERATIONS.md) before starting maintenance.
Docker is not required; setup, tests, builds and maintenance run directly on Linux/WSL.

## Data flow and storage

```mermaid
flowchart LR
    Sources[US / CN feeds and broker exports] --> Raw[Raw receipts and provenance]
    Raw --> Stage[Source staging]
    Stage --> Merge[Verified merge into DuckDB]
    Merge --> Lake[Immutable Parquet release]
    Lake --> Readers[SDK / HTTP / filtered exports]
    Readers --> Consumers[Consumer applications]
```

The managed installation keeps its live runtime at
`/home/vic/data_providers/runtime` on the host. Code and storage roots are separate.
Use `data_providers.runtime` for ingestion and `MarketData(home=...)` for reads.
Do not recreate stores inside consumer projects.

Native jobs use `.venv-native` and private Python in `runtime/python` (or `.python-native` for a fresh setup).
The `.venv` compatibility symlink selects the native environment. Trading exports
are read directly from the mounted Windows folder configured as
`[paths].trading_logs_dir` (or an explicit `TRADING_LOGS_DIR`).

## Evidence and completion

A completed request can be empty or refused. Downloaded, verified merged and
published rows are different checkpoints. Publication verifies integrity; it does
not establish complete coverage, timeliness, NBBO eligibility or validated consumer
performance. See [validation](docs/VALIDATION.md) and source/method limitations.

[AGENTS.md](AGENTS.md) defines project working rules. The machine-readable
market scope (local `docs/requirements/MARKET_DATA_SCOPE_20261019.json`) overrides older
global inventories; historical evidence does not expand acquisition.
