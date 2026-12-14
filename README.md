# SECOP Ledger

**English** · [Español](README.es.md)

[![CI](https://github.com/JaimeGranados/secop-ledger/actions/workflows/ci.yml/badge.svg?branch=develop)](https://github.com/JaimeGranados/secop-ledger/actions/workflows/ci.yml)

Colombian public contracts change after they are signed: their status, payments, end date and
value. The public source shows only **today's** version, sends duplicates, and keeps no history.

**SECOP Ledger** is a daily batch pipeline that keeps the **full history of 2 million contracts**,
never counts a record twice, and **proves every number against the source** with reconciliation
checks between layers.

- **Source:** [SECOP II - Contratos Electrónicos](https://www.datos.gov.co/d/jbjy-vk9h)
  (datos.gov.co, Socrata API), contracts signed since 2025-01-01: **2,038,960 rows** on 2026-12-14.
- **Stack:** Python · DuckDB · dbt · Parquet · pytest · GitHub Actions · Backblaze B2 (S3 API) · uv. Cost: **$0**.
- **Status:** running every day since 2026-11-10. Since 2026-12-01 it runs **in the cloud** (GitHub Actions +
  object storage): nothing runs on a PC. Airflow DAG included as an option.

## Headline numbers

Measured by the pipeline, history 2026-11-10 → 2026-12-14 (26 of 35 days collected). Every number comes from
[`analysis/RESULTS.md`](analysis/RESULTS.md), which is generated from SQL. None is estimated.

| Question | Answer |
|---|---|
| How many contracts are modified after signing? | **25.7%** of the contracts signed in 2025 (35.8% of 2026). |
| How many days are added to contracts? | **23.9%** of contracts got added days; median extension **53 days**. Supervision (46.7%) and public works (36.1%) get them most. |
| How fast are contracts paid? | 6–11 months after signing, the median contract had **66.7%** of its value paid; after 12+ months, 86.2%. |
| Where are contracts now? | 46.6% in execution, 26.2% modified, 24.8% finished or closed. |
| How dirty is the source? | **83.8%** of 739,014 changes had **no new change date** in the source (`ultima_actualizacion`), so an incremental load on that column would miss them. |

> A modified contract or added days are normal in public contracting. These numbers describe
> facts; they are not evidence that anything was done wrong.

## How it works

```mermaid
flowchart LR
    API["datos.gov.co<br/>Socrata API"] -->|"keyset pagination<br/>schema check"| RAW
    subgraph daily["Daily batch, GitHub Actions"]
        RAW["<b>raw</b><br/>full snapshot, Parquet<br/>all text, one folder per day"]
        SILVER["<b>silver</b><br/>typed · deduplicated<br/>quarantine · quality flags"]
        CHANGES["<b>changes</b><br/>baseline / new /<br/>changed / disappeared"]
        GOLD["<b>gold</b> (dbt)<br/>SCD Type 2 history<br/>star schema · daily quality"]
        RAW --> SILVER --> CHANGES --> GOLD
    end
    GOLD --> SQL["5 business questions<br/>analysis/RESULTS.md"]
```

| Layer | What it does | Check that stops the run |
|---|---|---|
| **raw** | Downloads the full slice every day (81 pages of 25,000 rows, about 30 min) into `ingest_date=X.tmp`, then renames it. Every value is stored as text. | rows written = source `count(*)`; a missing source column stops it before downloading |
| **silver** | Types, cleans statuses, removes identical duplicates, sends unusable rows to quarantine, flags suspicious ones, adds a row hash of the 7 tracked columns. | raw = snapshot + quarantine + duplicates removed |
| **changes** | Compares today's snapshot with the last one: `new`, `changed`, `disappeared`. Day 1 is the `baseline`. | today = previous + new − disappeared |
| **gold** | dbt models: `contract_history` (SCD Type 2), `dim_contract`, `dim_entity`, `dim_supplier`, `dim_date`, `fct_contract_changes`, `fct_daily_quality`. | 59 dbt tests, incl. current versions = latest snapshot (row hash) |

The grain of every table is in [`docs/data-model.md`](docs/data-model.md).

## Design decisions

Each decision comes from a measured number.

- **A full snapshot every day, not an incremental load.** The source's change date
  (`ultima_actualizacion`) was empty for about half of the contracts, and in practice **83.8%** of the
  changes the pipeline found came with no new change date. Comparing full snapshots is the only way to
  see every change. *First correct, then cheap.*
- **Keyset pagination on the row id (`:id > last_id`), not `$offset`.** Rows are added while a
  30-minute download runs, and offsets shift. Keyset reads are also idempotent, so a page broken by
  a network error is safely asked again.
- **Staging → reconcile → publish.** A day is written to `ingest_date=X.tmp` and renamed only when its
  row count matches the source. In the first 12 days, 6 runs were interrupted (a closed console window,
  a network reset): **none of them published anything**. A lost day is never a corrupt day.
- **Change events are the history.** `contract_history` (SCD Type 2) is built from the events, not by
  comparing every snapshot. Baseline + events rebuild any day, so old full snapshots can be deleted.
- **Versions only for business changes.** Only 7 columns open a version (status, value, invoiced,
  paid, pending, added days, end date). A typo fixed in a description is not a change.
- **Missed days are visible, not hidden.** A change seen after a missed day keeps `gap_days`: we know
  *that* it changed, not on which day. `fct_daily_quality` has one row per calendar day, also the
  missed ones.
- **Quarantine only what can't be used; flag the rest.** Rows without a key go to quarantine.
  Suspicious but usable rows (a contract worth 944 trillion COP, paid > value) stay, with a flag.
- **Personal data is minimized.** The 20 columns with personal data (ID numbers, bank accounts,
  officials' names) are never downloaded. 91% of suppliers are people, so gold shows a supplier's name
  only for companies; a dbt test fails if a person's name reaches gold.
- **A data contract with the source.** [`secop_contratos.yaml`](src/secop_ledger/contracts/secop_contratos.yaml)
  lists the 57 columns we use (source type, silver type, required, tracked), the 20 we never request,
  and what happens when the source breaks it. The code reads its column lists from it. Before every
  download the collector compares the source's metadata with it: a **missing column stops** the run
  (1 s, nothing downloaded); a **changed type only warns**, because raw is all text and a day not
  collected is lost for good.
- **Store the small state every day, the full row only when it changes.** The silver snapshot keeps
  only what change detection needs (the 7 tracked columns, status, flags, hashes); the full row goes to
  an attributes table only when a contract is new or changed. **466 → 135 MB a day (−71%)**, and dbt
  went from 214 s to 48 s. A dbt test proves every day that the newest attribute row matches today.
- **Cloud on free tiers, sized by measurement.** Backblaze B2 gives 10 GB of storage but only **1 GB
  of free download a day**, so a run never pulls the whole lake: the GitHub Actions cache is the working
  copy, and the bucket is read only on a cache miss, and then only what a run needs (manifests,
  attributes, change events and the newest snapshot: about 950 MB, not 5 GB). Retention keeps raw for
  3 days and snapshots for 7; the history lives in the change events, kept forever.
- **A scheduled run that never comes is a lost day.** GitHub's schedule is best effort (one day it
  dropped the run, another it started 8.5 hours late). The workflow has three cron times; the first step
  asks the **bucket** whether today's files are all there and stops in seconds if so. It fails open:
  running a day twice is safe, missing it is not.
- **DuckDB and Parquet, no server.** 2M rows fit on one machine. DuckDB is limited to 2 GB of RAM and
  2 threads so the pipeline runs on a shared 12 GB desktop.

## Tests and CI

- **117 pytest tests:** pagination, retries, idempotent loads (the same day twice replaces, never
  appends), every silver rule, change detection, the data contract, monitoring, cloud storage and
  retention (on a fake S3), the report.
- **59 dbt tests:** keys, relationships, a unit test of the SCD Type 2 logic, no overlapping versions,
  one current version per contract, manifests = data, every collected day reconciles, no person names.
- **CI (GitHub Actions):** on every PR, ruff + pytest + **the whole pipeline end to end on synthetic
  data** ([`scripts/make_ci_fixture.py`](scripts/make_ci_fixture.py)). The real data is never in git,
  so the fixture creates 6 fake contracts over 3 days with every case the pipeline handles: a duplicate,
  an unusable row, an undated change, a new and a disappeared contract, a missed day, a person as supplier.

## Run it

Needs [uv](https://docs.astral.sh/uv/). Windows commands; the Python is the same on any OS.

```powershell
uv sync
uv run python -m secop_ledger.ingest.collect       # raw: today's snapshot (about 30 min, 530 MB)
uv run python -m secop_ledger.silver.build         # silver: every raw day without silver
uv run python -m secop_ledger.silver.changes       # changes: every silver day without changes
uv run dbt build --project-dir dbt --profiles-dir dbt   # gold + 59 tests
uv run python -m secop_ledger.report               # analysis/RESULTS.md
```

`scripts/run_pipeline.sh` (cloud) and `scripts/run_collector.ps1` (Windows) run the steps in order,
each only if the previous one worked, then the data checks.

### In the cloud (production)

[`.github/workflows/daily.yml`](.github/workflows/daily.yml) runs every day on GitHub Actions:

```
storage done? -> restore cache -> storage pull (only what is missing) -> collect -> silver -> changes
  -> dbt build -> checks -> storage push -> retention -> save cache
```

- **Measured (2026-12-05 → 12-14):** every day collected and pushed, a full run takes 30–60 min (most of
  it is the 2M-row download), a backup run on a day already done stops in about 15 s.
- The bucket is private (silver still has supplier names) and holds about 3.4 GB of the 10 GB free.
- The storage code (`src/secop_ledger/storage.py`, boto3) speaks the S3 API, so it works on AWS S3 or
  Cloudflare R2 with only a different endpoint.

### Monitoring

Three layers, each for a different way to fail ([`docs/runbooks.md`](docs/runbooks.md) says what to
do for each alert):

| Layer | Catches | How |
|---|---|---|
| Step alert | a step exits with an error | phone push + email ([ntfy](https://ntfy.sh)) with the last log lines |
| Data checks | a green run with bad data: missed day, source not refreshed, row drop > 1 %, slow run | `secop_ledger.monitor.checks` after dbt; silent when all is OK |
| Heartbeat | the run never happened or hung | [healthchecks.io](https://healthchecks.io) alerts when the ping does **not** arrive |

Alerts never fail the pipeline, and the push is sent even if the email is refused.

### Run with Airflow (optional)

The same pipeline as an Airflow 3.4 DAG (`airflow/dags/secop_daily.py`), in Docker Compose:

```powershell
docker compose -f airflow/docker-compose.yaml up -d --build   # UI: http://localhost:8080
```

```
heartbeat_start -> collect -> silver -> changes -> dbt_build -> checks -> heartbeat_ok
```

- **Thin DAG:** each task calls the same command as the script. The logic and its tests stay in the
  package. The pipeline has its own virtual environment in the image (from `uv.lock`), apart from
  Airflow's, so their dependencies never clash.
- **Slim setup for a small PC:** LocalExecutor + Postgres, no Celery or Redis. About 800 MB of RAM.
- **Retries are safe because every step is idempotent.** `execution_timeout` turns a hang into a
  failure. The alert callback runs only after the last retry.
- **`catchup=False`, and the collector ignores the logical date:** the source keeps no history, so a
  run for an old date would download today's data. Missed days are alerts, not backfills.

**Why production does not use Airflow:** for one daily job, Airflow adds 4 containers and needs an
always-on machine with Docker (on my home PC, Docker Desktop starts only after someone signs in). Measured on the
same data: `dbt build` takes **93 s in Docker vs. 59–70 s on Windows** (+40 %, reading `E:` through
WSL). GitHub Actions runs the same steps for $0. Airflow becomes the right tool with more pipelines.

## Project layout

```
src/secop_ledger/
  contracts/  the data contract with the source (YAML)
  ingest/     Socrata client, collector, raw writer (staging -> publish)
  silver/     typing and cleaning rules, change detection
  monitor/    data checks, notifications (ntfy), heartbeat (healthchecks.io)
  storage.py  push / pull / retention / done on the S3-compatible bucket
  report.py   runs analysis/*.sql and writes RESULTS.md
dbt/          gold layer: staging, intermediate, marts, tests
airflow/      Airflow DAG, Dockerfile and Docker Compose (optional)
analysis/     the 5 business questions (SQL) and RESULTS.md
docs/         data model (questions, grain, decisions with numbers), runbooks
scripts/      daily run (bash for the cloud, PowerShell for Windows), data profile, CI fixture
.github/      CI and the daily cloud workflow
tests/        pytest
```

## Honest limits

- **History is short and has gaps.** It started on 2026-11-10 on a shared home PC, which missed 9 of
  the first 35 days. Since the move to the cloud, the only missed day is 2026-12-02 (GitHub dropped the
  scheduled run, before the backup times existed). Q3 compares contracts of different ages on one day instead of following the same
  contracts over time, and "time spent in each status" (Q4) needs months of history.
- **The cloud runs on free tiers.** GitHub's schedule is best effort, and GitHub turns off scheduled
  workflows after 60 days without commits; the heartbeat alerts if that happens. The pipeline is meant
  to run during my job search and then be stopped on purpose.
- **No cloud warehouse yet.** DuckDB locally; the SQL moves to BigQuery or Snowflake with little change.
- **Source dates are not checked against reality.** If an entity reports a payment late, the pipeline
  sees it late.

## Problems I hit

- The API returns only **1,000 rows** when no `$limit` is given, with no error.
- Closing the scheduler's console window killed the run: the task now runs in the background.
- A connection reset **in the middle** of a page is not retried by urllib3's `Retry`: added a retry
  around the whole request.
- DuckDB **copied a CTE used twice** and spilled to disk: 480 s → 31 s with one window function (`QUALIFY`).
- A 4-byte file left in a `.tmp` folder broke every query that globbed `*/`: the sources now only
  match finished days (`ingest_date=*[0-9]/`).
- The PC **slept in the middle of a download**, and meanwhile the source reloaded the dataset. Every
  reload gives every row a **new `:id`**, so the keyset read went on in a new id space and read about
  750,000 rows twice. The count check caught it (the day was lost, not corrupted). Now the collector
  compares the source version (`rowsUpdatedAt`) before and after and reads again if it changed, and it
  keeps the PC awake while it downloads.
- In Airflow, a manual run with a logical date before `start_date` is green but **runs no task**.
- The source sometimes sends a raw tab or control character inside a JSON string, and strict JSON
  parsing killed the run: the client now parses with `strict=False` (it is data, not an error).
- The first cloud runs failed on Backblaze B2's **1 GB a day** free download limit (with a $0 cap, a
  passed limit refuses every request): the cache became the working copy and the pull got a budget.
- With no raw Parquet in the cloud lake, dbt's `read_parquet` failed with "No files found": a macro now
  checks that files exist and the daily quality falls back to the manifests.

## Roadmap

- [x] Daily raw snapshot with reconciliation
- [x] Silver: types, deduplication, quarantine, flags
- [x] Change detection and SCD Type 2 history (dbt)
- [x] Star schema, daily quality, the 5 business questions
- [x] CI with an end-to-end run on synthetic data
- [x] Alerts when a run fails or a check finds something wrong, plus a heartbeat
- [x] Cloud runner (GitHub Actions + object storage), with backup schedules
- [x] Airflow DAG with retries and timeouts, Docker Compose (optional)
- [x] Narrow daily snapshot and a retention policy
- [x] Data contract with the source (YAML), checked before every download
- [ ] v2: BigQuery (sandbox) with dbt-bigquery
- [ ] v2: measure an incremental (watermark) load against the full snapshot
