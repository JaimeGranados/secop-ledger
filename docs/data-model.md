# Data model

**English** · [Español](data-model.es.md)

This document defines **what the pipeline must answer** and **what one row means in every table**
(the grain). Everything else (columns to pull, tables, tests) follows from it.

## 1. Business questions

The pipeline exists to answer these five questions. Each one is a SQL query in `analysis/` with its
result in the README.

| # | Question | Main columns | Answered by |
|---|---|---|---|
| Q1 | Which public entities change their contracts most after signing? | `estado_contrato`, `valor_del_contrato`, `dias_adicionados`, `fecha_de_fin_del_contrato` | `contract_history` + `dim_entity` |
| Q2 | How many days are added to contracts, by sector and contract type? | `dias_adicionados`, `sector`, `tipo_de_contrato` | `contract_history` (current version) |
| Q3 | How fast do entities pay? (paid vs. contract value over the life of a contract) | `valor_del_contrato`, `valor_facturado`, `valor_pagado` | `contract_history` |
| Q4 | Which statuses do contracts move through, and how long do they stay in each one? | `estado_contrato`, `ultima_actualizacion` | `fct_contract_changes` |
| Q5 | How dirty is the source every day? (duplicates, rejected rows, changes the source did not date) | all | `fct_daily_quality` |

### Headline number for each question
Each answer ends in **one sentence with a real, measured number** for the top of the README.
The `X` values are filled only after the pipeline has measured them. No number is estimated or invented.

| # | Headline (template) |
|---|---|
| Q1 | "X% of contracts signed in 2025 changed after signing; the top 10 entities account for Y% of all changes." |
| Q2 | "Contracts got X added days on average; in sector S it was Y days." |
| Q3 | "After 6 months, contracts had X% of their value paid (median)." |
| Q4 | "Contracts spend a median of X days in status S before they close." |
| Q5 | "The source sends X duplicate rows and Y undated changes per day; the pipeline counts none of them twice." |

### Pipeline numbers (also for the README)
Measured by the pipeline itself and stored in `fct_daily_quality` and the run logs:

- Rows processed per run, and total contracts tracked.
- Contract changes captured since the first run (history the source does not keep).
- Duplicate rows blocked, and rows sent to quarantine.
- Reconciliation: % of source rows explained (silver + quarantine = raw).
- Run time and cost per run ($0).
- Days of history collected without a gap.

> **What the data does not prove.** A modified contract or added days are normal in public
> contracting. These numbers describe facts; they are not evidence that anything was done wrong.

## 2. Scope (the slice)

Contracts with `fecha_de_firma >= 2025-01-01` (about 2M rows on 2026-11-10). Changes to those
contracts are tracked forever, also after 2025.

## 3. Tables and grain

| Layer | Table | Grain: one row = | Key |
|---|---|---|---|
| raw | `raw/contracts/ingest_date=YYYY-MM-DD/*.parquet` | one record **as the API returned it** on one ingestion day (may contain duplicates) | none (append only) |
| silver | `contracts_snapshot` | one contract on one ingestion day — **narrow**: only the tracked columns, status group, `ultima_actualizacion`, flags, `row_hash` and `full_hash` | `id_contrato`, `ingest_date` |
| silver | `contracts_attributes` | the **full typed row** of one contract on a day it was new or changed in **any** column (`full_hash`). Day 1: every contract. The newest row per contract = its current values. | `id_contrato`, `ingest_date` |
| silver | `contracts_quarantine` | one rejected raw record on one ingestion day, with the reason | `ingest_date`, `socrata_id` |
| silver | `contract_changes` | one contract that is **new, changed or disappeared** compared with the previous snapshot (the first day: every contract, as `baseline`). Unchanged contracts are not stored. Baseline + all events = the full history, so old full snapshots can be deleted. | `id_contrato`, `ingest_date` |
| gold | `dim_contract` | one contract: what it is and who signed it (current values, SCD Type 1). Links `contract_history` to the other dims. | `id_contrato` |
| gold | `dim_entity` | one public entity (current values, SCD Type 1) | `entity_key` (from `codigo_entidad`) |
| gold | `dim_supplier` | one supplier (current values, SCD Type 1) | `supplier_key` (from `codigo_proveedor`) |
| gold | `dim_date` | one calendar day | `date_key` |
| gold | `contract_history` | one **version** of one contract: a period where its tracked columns did not change (SCD Type 2) | `version_key` (`id_contrato@valid_from`); `valid_from`, `valid_to`, `is_current` |
| gold | `fct_contract_changes` | one detected change of one contract (old value → new value) | `id_contrato`, `changed_on`, `column_name` |
| gold | `fct_daily_quality` | one ingestion day: rows received, duplicates, rejected, changed, new | `ingest_date` |

### Tracked columns (they open a new version in `contract_history`)
`estado_contrato`, `valor_del_contrato`, `valor_facturado`, `valor_pagado`,
`valor_pendiente_de_pago`, `dias_adicionados`, `fecha_de_fin_del_contrato`.

A change in any other column (for example a typo fixed in the description) writes a new row in
`contracts_attributes` (so `dim_contract` shows the new text) but does **not** open a new version.
Reason: versions must mean a business change, not noise.

### Change detection
**Version 1: a full snapshot of the slice every day**, then a row hash of the tracked columns
compared with the previous day's snapshot.

Why not an incremental pull with a watermark (`ultima_actualizacion > last run`)? Measured on
2026-11-10:

| Signing year | Contracts | With `ultima_actualizacion` |
|---|---|---|
| 2025 | 1,017,076 | 632,595 (62%) |
| 2026 | 952,664 | 339,087 (36%) |

About **half of the slice has no change date**, and the newest value was 5 days old. An incremental
pull would never see changes to those contracts. Only comparing full snapshots finds them.

Cost of the full pull: one 50,000-row page (all columns) took about 46 s, so the slice
(about 2M rows) takes roughly 20–30 min per day. That is fine for a daily batch.

**First real run (2026-11-10):** 1,969,740 rows written = 1,969,740 at the source (difference 0),
79 pages, 26.5 min, **526 MB** of Parquet (zstd). Two free-text columns are 56% of the size:
`objeto_del_contrato` (154 MB) and `descripcion_del_proceso` (138 MB). That is about 16 GB per
month, so raw needs a **retention policy**, decided with the silver layer: keep the first full
snapshot plus a daily table of new or changed rows only, and delete full snapshots after about
30 days.

**Narrow snapshot + attributes delta (2026-11-27).** The download stays full (the source can't
say what changed), but silver no longer stores every full row every day. Measured on real data:

| | Before | After |
|---|---|---|
| Silver per day (11-26) | 466 MB (all 69 columns, 2,013,363 rows) | ~120 MB narrow snapshot + 18.5 MB attributes (−70%) (84,538 rows: 5,611 new + 78,927 changed) |
| Rows that changed in any column, per day | — | 16,319 (11-23) to 125,779 (11-21, after a 2-day gap): 1–6% |

- `full_hash` = every column **except `socrata_id`**: the source gives every row a new `:id` on each
  reload, and with it all 2,013,363 rows looked changed.
- The delta is exact, so there is no need for a weekly full snapshot: the dbt test
  `assert_attributes_match_latest_snapshot` checks every day that the newest attribute row of each
  contract has the same `full_hash` as the newest snapshot.
- `int_contracts_latest` reads the delta (about 2M rows + ~5% per day) instead of every snapshot
  (2M rows per day).
- Days depend on each other (the delta compares with the previous snapshot), so silver is built
  oldest first. A gap compares with the last snapshot we have, like change detection.

Version 2 (an optimization, with a measured reason): add the incremental pull and compare it with
the full snapshot. The result ("the watermark alone misses X% of the changes") goes in the README.

## 4. Silver rules (from profiling day 1)

Profile of the raw snapshot of 2026-11-10 (1,969,740 rows), made with
`uv run python scripts/profile_raw.py`. Every rule below comes from a measured number.

**Principle:** quarantine is only for rows that **can't be used** (no key, or a value that doesn't
convert to its type). Rows that are usable but **suspicious** stay in silver with a quality flag:
the course rule "flag outliers, don't delete them". Gold metrics decide whether to exclude
flagged rows, and say so.

| Dimension | Finding (day 1) | Silver rule |
|---|---|---|
| Uniqueness | 111 `id_contrato` appear twice; **all 111 pairs are identical** in every column except `socrata_id` | Keep one row per `id_contrato` (lowest `socrata_id`, deterministic). If copies ever **differ**, quarantine both and fail the quality check: we can't know which one is true. |
| Validity | 0 values fail the cast: all money is a valid decimal, all dates are valid timestamps | Types: money `DECIMAL(38,2)`, days `BIGINT`, dates `TIMESTAMP`. A value that fails the cast → quarantine (expected 0; a non-zero day means the source changed). |
| Validity (range) | Values that convert but are impossible: `valor_del_contrato` up to 944 trillion COP; `dias_adicionados` up to 730,577 (2,000 years); `fecha_de_fin_del_contrato` from year 0025 to 5025; `fecha_de_inicio_del_contrato` from 1899 | Flags `flag_implausible_value`, `flag_implausible_date`. Thresholds in one config table, not hidden in SQL. |
| Consistency | `valor_pendiente_de_pago` < 0: 624 · paid > contract value: 623 · invoiced > value: 889 · end before start: 618 · contract value = 0: 10,182 | Flags (`flag_paid_over_value`, `flag_end_before_start`, ...). Counted every day in `fct_daily_quality`. |
| Consistency (status) | 7 statuses with mixed capitalization: `En ejecución` 950,165 · `Modificado` 490,778 · `Cerrado` 287,225 · `terminado` 187,965 · `Aprobado` 36,642 · `cedido` 13,514 · `Suspendido` 3,451 | A mapping table (dbt seed): raw text → clean status → group (active / closed). A status that is not in the table fails a test: a new status must be classified by a person, not guessed. |
| Consistency (placeholders) | `ciudad` = "No Definido": 357,622 (18%) · `departamento`: 36,755 · `orden`: 2 · `tipodocproveedor`: 3,145 | "No Definido" → `NULL` in silver (unknown is unknown; a fake city would be counted as a real one). Gold shows it as "Sin definir". |
| Consistency (case) | `sector` mixes "deportes" with "Educación Nacional" | Trim spaces; keep the original text; compare and group on a normalized key. |
| Completeness | Nulls: `fecha_de_notificaci_n_de_prorrogaci_n` 93.6% · liquidation dates 88.7% · `ultima_actualizacion` 50.7% · `fecha_de_inicio_del_contrato` 1.9% · all other columns 0% | Required (null → quarantine): `id_contrato`, `fecha_de_firma`, `valor_del_contrato`, `estado_contrato`. Everything else may be null. |
| Distribution | `dias_adicionados` > 0 in 440,819 contracts (22.4%); median 60 days, p95 163 days | Baseline for alerts and for Q2. |
| Privacy | `tipodocproveedor`: 86.6% "Cédula de Ciudadanía" → most suppliers are **people**, not companies | Confirms the rule: results by entity, never by supplier name. |

**First silver build (day 2026-11-10, 76 s):**
1,969,740 raw = 1,969,629 snapshot + 0 quarantine + 111 duplicate copies removed (0 conflicting
duplicates). Flags: value zero 10,182 · invoiced over value 889 · negative pending 624 · paid over
value 623 · end before start 618 · implausible value 45 · implausible date 14.

Design note: a first version copied the 2M rows into DuckDB temporary tables five times and ran
for more than 10 minutes with 2.8 GB of RAM. The final version uses views, one small decision
table (id + keep / duplicate / quarantine) and writes the outputs in a stream: 76 s.

## 5. Personal data

Rule: personal data is **removed at ingestion** (the API `$select` only asks for the columns we
need), so it never reaches the disk, the repo or the README.

| Columns | Decision |
|---|---|
| `nombre_*`, `tipo_de_documento_*`, `n_mero_de_documento_*` of the expense officer (ordenador del gasto), payment officer and supervisor | Not pulled |
| `nombre_representante_legal`, `identificaci_n_representante_legal`, `tipo_de_identificaci_n_representante_legal`, `g_nero_representante_legal`, `domicilio_representante_legal`, `nacionalidad_representante_legal` | Not pulled |
| `nombre_del_banco`, `tipo_de_cuenta`, `n_mero_de_cuenta` | Not pulled |
| `documento_proveedor` | Not pulled. `codigo_proveedor` (SECOP's own code) is the supplier key: on 2026-11-10 it was filled in 100% of the slice, with 732,852 distinct codes vs. 727,835 distinct documents (almost 1 to 1). So no hash of the personal ID is needed. (A plain hash of a 10-digit ID can be reversed by trying all numbers; if it is ever needed, use an HMAC with a secret key from `.env`.) |
| `proveedor_adjudicado` (supplier name) | Kept locally in silver (it can be a person's name). On 2026-11-21, 91% of suppliers were people (Cédula). **Gold (`dim_supplier`) shows the name only for companies (NIT)**; people get `supplier_kind = 'person'` and no name. A dbt test (`assert_no_person_names_in_gold`) fails if a person's name reaches gold. The README shows results by **entity**, never by supplier name. |

## 6. Data contract

The expectations about the source live in one file:
[`src/secop_ledger/contracts/secop_contratos.yaml`](../src/secop_ledger/contracts/secop_contratos.yaml)
(shape inspired by the Open Data Contract Standard v3, simplified). It is a **consumer-side** contract:
SECOP doesn't sign it; it writes down what this pipeline expects and is checked every day.

| What it holds | Who reads it |
|---|---|
| The 57 columns, in raw order, with `source_type` (Socrata) and `type` (silver: text, money, integer, timestamp) | collector `$select`, raw writer, silver casts |
| `required_columns` (4) | silver quarantine |
| `tracked_columns` (7), **in order** (row_hash joins them in this order) | change detection, SCD2 |
| `never_request` (the 20 personal columns of section 5) | collector; the loader refuses a personal column in the selected list |
| `placeholders` (`no definido`) | silver |
| `on_violation`, `quality` (volume, freshness, reconciliations) | documentation of what the code enforces |

**Checks.** Before every download the collector reads the dataset metadata (`dataTypeName` of every
column, 1 request) and compares it with the contract:

| Source vs contract | What happens | Why |
|---|---|---|
| A contract column is missing | **stop**, exit 1, nothing downloaded | the `$select` would fail anyway |
| A column changed type (e.g. `valor_pagado` number → text) | **warn**: the day is saved, the change goes to the manifest (`contract.type_changes`), the data checks send a WARN (runbook `type-drift`) | raw stores text, so nothing breaks at ingestion; silver's casts + quarantine decide row by row. A day not collected is lost for good |
| A new column in the source | ignored | we only request what the contract lists |

By hand, without downloading: `uv run python -m secop_ledger.contract`.

**Two ids are numbers in the source and text in silver:** `codigo_entidad` and `nit_entidad`
(`source_type: number`, `type: text`). They are labels; as numbers they would lose leading zeros.

**Versioning:** patch = wording, minor = a new optional column or a new accepted source type, major =
a removed, renamed or retyped column. The version is written in every raw manifest
(`contract.version`), so each day says which contract it was checked against.
