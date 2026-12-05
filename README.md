# FHIR API Data Ingestion & Analytics — Medallion Lakehouse on Databricks

Incremental ingestion of four FHIR R4 resources (**Patient, Encounter, Observation, Condition**) from the public HAPI FHIR server (`https://hapi.fhir.org/baseR4`) into a **Raw → Bronze → Silver → Gold** lakehouse with metadata columns, API call logging, SCD Type 2 history and an orchestrated pipeline.

> **Platform:** Databricks (Unity Catalog, serverless compute) instead of Microsoft Fabric. See [Fabric → Databricks substitutions](#fabric--databricks-substitutions) and [Limitations](#limitations--disclosures).

---

## Architecture

```mermaid
flowchart LR
    API["HAPI FHIR R4 API"] -->|"incremental _lastUpdated day windows + pagination"| EX["Extractor: extract/fhir_extract_colab.py"]
    EX -->|"raw JSON pages + call manifest (zip)"| RAW[("RAW: UC Volume fhir_raw.api_responses")]
    RAW -->|"02_land_raw"| LOG[("fhir_meta.api_call_log")]
    RAW -->|"03_bronze_load (per resource)"| BR[("BRONZE: Delta tables")]
    LOG -->|"metadata join"| BR
    BR -->|"05_silver_build (per resource, SCD2)"| SI[("SILVER: history tables + current views")]
    SI -->|"07_gold_views"| GO[("GOLD: reporting views")]
    JOB["Databricks Job: fhir_medallion_pipeline"] -.orchestrates.-> RAW
    JOB -.-> BR
    JOB -.-> SI
    JOB -.-> GO
```

**Storage (Unity Catalog, catalog `workspace`):**

| Layer | Object | Contents |
|---|---|---|
| Raw | Volume `workspace.fhir_raw.api_responses` | API responses saved byte-for-byte as received |
| Bronze | `workspace.fhir_bronze.{patient, encounter, observation, condition}` | One row per FHIR resource, original JSON + metadata (Delta) |
| Silver | `workspace.fhir_silver.{resource}_history` | Flattened, cleaned, SCD Type 2 history (Delta) |
| Silver | `workspace.fhir_silver.{resource}` (views) | Current version only, one row per resource id |
| Gold | `workspace.fhir_gold.*` (views) | Star-schema views + summary views for reporting |
| Metadata | `workspace.fhir_meta.api_call_log` | One row per API call (page) |
| Metadata | `workspace.fhir_meta.pipeline_run_log` | One row per pipeline step |
| Metadata | `workspace.fhir_meta.scd2_watermark` | Last Bronze load processed into Silver, per resource |

---

## Repository structure

```
README.md
extract/
  fhir_extract_colab.py        # API extraction: incremental windows, pagination, retries, call manifest
notebooks/
  00_config.py                 # ALL settings (catalog, schemas, API base URL, resources, page size) + helpers
  01_setup.py                  # creates schemas, Raw volume, log tables (idempotent)
  02_land_raw.py               # unzips extracted pages into the Raw volume, loads api_call_log
  03_bronze_load.py            # parameterised: JSON -> Bronze Delta, one resource per run
  04_run_bronze_all.py         # manual helper: runs 03 for all resources in order
  05_silver_build.py           # parameterised: flatten, clean, dedupe, SCD Type 2
  06_run_silver_all.py         # manual helper: runs 05 for all resources
  07_gold_views.py             # creates Gold views
  08_scd2_test.py              # SCD2 verification test (simulated change, clearly labelled)
  09_create_job.py             # creates the Databricks Job via the Databricks SDK (pipeline as code)
pipeline/
  job_definition.json          # exported definition of the Databricks Job
screenshots/                   # evidence of each requirement (see checklist)
```

---

## Layer details

### Raw layer — API responses as received, bucketed by date
Path pattern inside the volume:

```
/Volumes/workspace/fhir_raw/api_responses/
  <Resource>/load_date=<YYYY-MM-DD>/run_id=<extraction run id>/page_0001.json
  _manifest/api_call_log_<run_id>.jsonl      # one line per API call
  _archive/<timestamp>_fhir_raw_export.zip   # processed extract archives
```

- **Incremental:** each resource is requested per daily window: `_lastUpdated=ge<day>&_lastUpdated=lt<day+1>&_sort=_lastUpdated&_count=100&_format=json`.
- **Pagination:** the extractor follows each Bundle's `link[relation="next"]` until no next page (capped at `MAX_PAGES_PER_WINDOW`).
- **Resilience:** retries with exponential backoff on timeouts / HTTP 429 / 5xx.
- Files are written with the exact response text (no reformatting).

### Bronze layer — `03_bronze_load` (Spark, not Dataflow)
Each Bundle page is read as a whole file, split into one row per `entry.resource`, and appended to a Delta table. Columns:

| Column | Meaning |
|---|---|
| `resource_type`, `resource_id`, `version_id`, `source_last_updated` | From the FHIR resource (`id`, `meta.versionId`, `meta.lastUpdated`) |
| `resource_json` | The resource exactly as returned (JSON text) |
| `record_hash` | SHA-256 of `resource_json`, used for change detection |
| `load_date`, `source_run_id`, `page_number`, `raw_file_path`, `bundle_id`, `full_url` | Lineage back to the Raw file |
| **`extraction_timestamp`** | When the API was called (from the call log) |
| **`api_url_or_params`** | Exact URL + query parameters of the call |
| `raw_saved_at` | When the Raw file was saved |
| `bronze_loaded_at`, `pipeline_run_id` | When / by which pipeline run the row was loaded |

Incremental: Raw files already present in Bronze (by `raw_file_path`) are skipped, so re-runs add 0 rows.

### Silver layer — `05_silver_build` (Spark; replaces Dataflow Gen2)
- **Cleaning:** rows without `resource_id` are dropped; FHIR JSON is flattened into typed columns with `try_cast` (bad values become NULL instead of failing). Column mappings are configuration (`FLATTEN` dict), one entry per resource.
- **Deduplication:** within each daily load, only the latest copy of a resource id is kept (`row_number()` by `source_last_updated`, `extraction_timestamp`).
- **SCD Type 2:** daily loads are processed in date order. A record is *new* if no current row exists, *changed* if its `record_hash` differs from the current row. Changed records: the current row is expired (`is_current = false`, `valid_to = new valid_from`) and the new version is inserted with `is_current = true`, `valid_to = NULL`. `valid_from` = FHIR `meta.lastUpdated` (fallback: extraction time).
- **Incremental:** a watermark (`fhir_meta.scd2_watermark`) stores the last `bronze_loaded_at` processed per resource.
- `fhir_silver.<resource>` views expose the current version only (one row per id).

Flattened columns:

| Resource | Columns |
|---|---|
| Patient | gender, birth_date, family_name, given_name, is_active, is_deceased, city, state, country |
| Encounter | status, class_code, encounter_type, patient_id, period_start, period_end, reason |
| Observation | status, category, obs_code, obs_name, patient_id, encounter_id, effective_at, value_numeric, value_unit, value_text |
| Condition | clinical_status, verification_status, condition_code, condition_name, patient_id, encounter_id, onset_at, recorded_at |

### Gold layer — `07_gold_views`

| View | Grain / purpose |
|---|---|
| `dim_patient` | One row per patient; full name, age_years, age_group, location |
| `fact_encounter` | One row per encounter; duration_hours, encounter_date, patient gender/age_group |
| `fact_observation` | One row per observation; numeric/text value, unit, patient attributes |
| `fact_condition` | One row per condition; status, code/name, onset, patient attributes |
| `vw_patient_demographics` | Patients by gender × age group |
| `vw_encounters_by_status` | Encounters, distinct patients, avg duration by status × class |
| `vw_top_conditions` | Condition frequency and distinct patients |
| `vw_observation_stats` | Count / avg / min / max per observation type and unit |
| `vw_ingestion_audit` | API calls, records received, first call / last save per resource and day |

### Table relationships

```mermaid
erDiagram
    DIM_PATIENT ||--o{ FACT_ENCOUNTER : "patient_id"
    DIM_PATIENT ||--o{ FACT_OBSERVATION : "patient_id"
    DIM_PATIENT ||--o{ FACT_CONDITION : "patient_id"
    FACT_ENCOUNTER ||--o{ FACT_OBSERVATION : "encounter_id"
    FACT_ENCOUNTER ||--o{ FACT_CONDITION : "encounter_id"
```

Keys come from FHIR references (`subject.reference = Patient/<id>`, `encounter.reference = Encounter/<id>`). Facts use LEFT JOINs to `dim_patient`; the flag `patient_in_dataset` shows whether the referenced patient was part of the extracted windows.

Lineage of every row: Gold → Silver (`resource_id`, `valid_from`) → Bronze (`raw_file_path`, `record_hash`) → Raw file → `api_call_log` (`api_url_or_params`, `api_called_at`, `saved_at`).

---

## Orchestration — Databricks Job `fhir_medallion_pipeline`

Created by `09_create_job` (definition exported to `pipeline/job_definition.json`). Ten notebook tasks, each depending on the previous one:

```
land_raw → bronze_Patient → bronze_Encounter → bronze_Observation → bronze_Condition
         → silver_Patient → silver_Encounter → silver_Observation → silver_Condition → gold_views
```

- Order Patient → Encounter → Observation → Condition comes from `RESOURCES` in `00_config` (not hardcoded in tasks).
- Each task receives `pipeline_run_id = {{job.run_id}}`, so `fhir_meta.pipeline_run_log` ties every step to the Job run.
- Metadata logging: API calls → `api_call_log`; every Bronze/Silver/Gold step → `pipeline_run_log`.
- All steps are idempotent: re-running loads only new data.

---

## How to run

1. Run `01_setup` once (creates schemas, volume, log tables).
2. Run `extract/fhir_extract_colab.py` (settings at the top: `DAYS_BACK`, `PAGE_SIZE`, `MAX_PAGES_PER_WINDOW`); it produces `fhir_raw_export.zip`.
3. Upload the zip to the volume `workspace.fhir_raw.api_responses`.
4. Run the Job `fhir_medallion_pipeline` (or create it first with `09_create_job`).
5. Optional: `08_scd2_test` demonstrates SCD Type 2 (run once).

All names and settings live in `00_config`.

---

## Results of the submitted run

Extraction windows: **2026-12-03** and **2026-12-04** (UTC), page size 100, max 5 pages per resource per day.

| Resource | API pages | Records received | Bronze rows | Silver current rows |
|---|---|---|---|---|
| Patient | 10 | 1,000 | 1,000 (+1 simulated SCD2 test row) | 1,000 |
| Encounter | 7 | 656 | 656 | 582 (duplicates removed) |
| Observation | 10 | 988 | 988 | 988 |
| Condition | 7 | 645 | 645 | 645 |

- Re-running Bronze and Silver loads 0 new rows (incremental, idempotent).
- SCD2 test: Patient `933794` family name `Thompson` → `Thompson-Updated` produced 2 history rows (old row expired with `valid_to` set, new row current). History 1,001 rows, current 1,000.
- Job run: all 10 tasks succeeded (2 min 32 s).

---

## Requirements checklist

| PDF requirement | Where it is met | Evidence |
|---|---|---|
| Databricks (Fabric alternative) | Whole project | screenshots |
| Source control (Git) | This repository | repo link |
| Patient, Encounter, Observation, Condition | `RESOURCES` in `00_config` | Bronze/Silver/Gold tables |
| Incremental fetch for 2–3 days with pagination | `extract/fhir_extract_colab.py` (`_lastUpdated` windows, `next` links) | `api_call_log`, `vw_ingestion_audit` |
| Store JSON response as-is | Raw volume, `page_NNNN.json` | Raw folder screenshot |
| Convert JSON to Delta | `03_bronze_load` | Bronze tables |
| Bronze layer | `fhir_bronze.*` | Bronze counts screenshot |
| `extraction_timestamp`, `api_url_or_params` | Bronze columns (and carried to Silver) | Bronze sample rows |
| Track when API called / when data saved | `api_call_log.api_called_at`, `saved_at`; `pipeline_run_log` | log tables |
| Detect daily changes, SCD Type 2 | `05_silver_build`, `*_history` tables | `08_scd2_test` screenshot |
| Raw layer bucketed by date, folder per API object | `<Resource>/load_date=…/run_id=…/` | Raw folder screenshot |
| Silver: clean and deduplicate | `05_silver_build` | current_rows = distinct_ids |
| Gold: reporting views | `07_gold_views` (9 views) | Gold counts screenshot |
| Dataflow Gen2 not used for JSON→table | JSON→table is Spark (`03_bronze_load`) | code |
| Pipeline: Patient → Encounter → Observation → Condition; transform, log, load | Job `fhir_medallion_pipeline`, `pipeline/job_definition.json` | Job graph + successful run screenshots |
| Metadata and versioning on all tables | metadata columns + `valid_from/valid_to/is_current` + run logs | table schemas |
| Modular, reusable, no hardcoding | `00_config`; parameterised notebooks; config-driven `FLATTEN` and job builder | code |
| Documentation of pipeline and table relationships | This README | — |
| Optional: XML format | Not done | — |
| Optional: Power BI report | Not done (see Limitations) | — |

---

## Fabric → Databricks substitutions

| Fabric (PDF) | Databricks (this project) | Notes |
|---|---|---|
| Lakehouse *Files* | Unity Catalog Volume | Same role: file storage by path |
| Lakehouse *Tables* | Unity Catalog managed Delta tables | Equivalent |
| Spark Notebooks | Databricks notebooks (PySpark/SQL, serverless) | Equivalent |
| Dataflow Gen2 (Silver) | PySpark in `05_silver_build` | Dataflow Gen2 does not exist in Databricks; the PDF allows Spark for Silver |
| Warehouse views (Gold) | SQL views in schema `fhir_gold` | Equivalent |
| Fabric Data Pipeline | Databricks Job (Workflows) | Equivalent task dependencies and parameters |

## Limitations & disclosures

1. **API extraction ran outside Databricks.** The Databricks serverless workspace used here restricts outbound internet to an allowlist; `hapi.fhir.org` failed DNS resolution from notebooks (screenshot `01_connectivity_blocked`). The extraction code (pagination, incremental windows, retries, call log) therefore ran in Google Colab and its output (raw pages + manifest) was uploaded to the Raw volume. All other layers run in Databricks. In a workspace with outbound access, the same extraction code can run as the first notebook task.
2. **"2–3 days" implemented as a backfill** of two daily `_lastUpdated` windows, each treated as a separate daily load, rather than running on 2–3 consecutive calendar days.
3. **Page cap:** max 5 pages × 100 records per resource per day to stay within free compute limits, so busy days (e.g. Patient) are a sample, not every update.
4. **SCD2 on real data:** no record changed between the two extracted days, so the SCD2 behaviour is demonstrated with one clearly labelled simulated change (`raw_file_path = 'SIMULATED/scd2_test'`, `pipeline_run_id = 'scd2_test'`).
5. **Referential coverage:** because resources are extracted by update date, many encounters/observations/conditions reference patients not in the extract (`patient_in_dataset = false`).
6. **Public test server data** is synthetic/test data and changes constantly; counts will differ on re-run.
7. The Job references notebooks by workspace path `/Users/<user>/fhir_assignment/`.
