# FHIR API Data Ingestion & Analytics (Medallion Lakehouse on Databricks)

This project pulls four FHIR R4 resources (Patient, Encounter, Observation, Condition) from the public HAPI FHIR test server (`https://hapi.fhir.org/baseR4`) and organises them into Raw, Bronze, Silver and Gold layers. Every row keeps metadata about the API call that produced it, changed records keep their history (SCD Type 2), and a Databricks Job runs the loading steps in the required order.

I used **Databricks** instead of Microsoft Fabric. The assignment allows Databricks free tier, and Fabric was not available to me. The Fabric-to-Databricks mapping is at the end of this file.

---

## 1. Architecture

![Architecture](architecture.png)

Data flows left to right:

1. **Extraction** (`extract/fhir_extract_colab.py`) calls the API one day at a time using `_lastUpdated`, follows the `next` link on every page, retries on errors, and saves every response exactly as received, plus a log of every call.
2. **Raw** is a Unity Catalog Volume holding those JSON files, in one folder per resource and per load date.
3. **Bronze** turns each file into Delta tables, one row per FHIR record, with the original JSON kept as text.
4. **Silver** flattens the JSON into columns, removes duplicates and keeps a full SCD Type 2 history.
5. **Gold** is a set of views for reporting.

Everything is in the Unity Catalog catalog `workspace`:

| Layer | Where | What is in it |
|---|---|---|
| Raw | Volume `fhir_raw.api_responses` | API responses as received |
| Bronze | `fhir_bronze.patient`, `encounter`, `observation`, `condition` | Original JSON plus metadata (Delta) |
| Silver | `fhir_silver.<resource>_history` and `fhir_silver.<resource>` | All versions, and a view with the current version only |
| Gold | `fhir_gold.*` | Reporting views |
| Metadata | `fhir_meta.api_call_log`, `pipeline_run_log`, `scd2_watermark` | Audit of API calls, pipeline steps and Silver progress |

---

## 2. Repository structure

```
README.md
architecture.png, pipeline.png, data_model.png
extract/
  fhir_extract_colab.py      API extraction (pagination, day windows, retries, call manifest)
notebooks/
  00_config.py               every setting and two helper functions (nothing hardcoded elsewhere)
  01_setup.py                creates schemas, the Raw volume and the log tables
  02_land_raw.py             unzips the extract into the Raw volume, loads api_call_log
  03_bronze_load.py          JSON to Bronze Delta, one resource per run
  04_run_bronze_all.py       helper for manual runs of notebook 03
  05_silver_build.py         flatten, clean, deduplicate, SCD Type 2
  06_run_silver_all.py       helper for manual runs of notebook 05
  07_gold_views.py           creates the Gold views
  08_scd2_test.py            SCD2 check using one clearly labelled simulated change
  09_create_job.py           creates the Databricks Job with the Databricks SDK
pipeline/
  job_definition.json        exported definition of the Job
screenshots/                 evidence for each requirement
```

---

## 3. How the layers work

### Raw
Folder pattern inside the volume:

```
/Volumes/workspace/fhir_raw/api_responses/
  <Resource>/load_date=<YYYY-MM-DD>/run_id=<extraction run>/page_0001.json
  _manifest/api_call_log_<run>.jsonl
  _archive/<timestamp>_fhir_raw_export.zip
```

Each resource is requested one day at a time with `_lastUpdated=ge<day>&_lastUpdated=lt<next day>`, 100 records per page, up to 5 pages. The extractor follows the `next` link on every page. Files are written exactly as the server returned them.

### Bronze (`03_bronze_load`)
Each page is read as one whole file, split into one row per record, and appended to a Delta table. Besides the original JSON, every row gets:

| Column | Meaning |
|---|---|
| `extraction_timestamp` | when the API was called |
| `api_url_or_params` | the exact URL, including query parameters |
| `raw_saved_at` | when the file was saved in Raw |
| `raw_file_path`, `load_date`, `page_number`, `source_run_id` | which Raw file the row came from |
| `record_hash` | SHA-256 of the JSON, used to detect changes |
| `bronze_loaded_at`, `pipeline_run_id` | when and in which pipeline run it was loaded |

Files already loaded are skipped, so running Bronze twice adds 0 rows.

### Silver (`05_silver_build`)
- **Cleaning:** rows without an id are dropped. Fields are pulled out of the JSON with `get_json_object` and cast with `try_cast`, so a bad value becomes NULL instead of stopping the job.
- **Deduplication:** within one daily load, only the latest copy of a record is kept.
- **SCD Type 2:** daily loads are processed in date order. A record is new if it has no current row, and changed if its `record_hash` differs from the current row. For a changed record, the old row gets `is_current = false` and a `valid_to`, and the new version is inserted as current.
- **Progress tracking:** `scd2_watermark` remembers the last Bronze load already processed per resource.
- `fhir_silver.<resource>` is a view over the history table showing only current rows.

#### How a Bronze row becomes a Silver row
| Bronze | Silver |
|---|---|
| `resource_id` | key of the record, one current row per id |
| `record_hash` | compared with the current row to decide "changed" |
| `source_last_updated` or `extraction_timestamp` | becomes `valid_from` |
| `resource_json` | split into typed columns (listed below) |
| `extraction_timestamp`, `api_url_or_params` | carried over unchanged |

| Resource | Silver columns taken from the JSON |
|---|---|
| Patient | gender, birth_date, family_name, given_name, is_active, is_deceased, city, state, country |
| Encounter | status, class_code, encounter_type, patient_id, period_start, period_end, reason |
| Observation | status, category, obs_code, obs_name, patient_id, encounter_id, effective_at, value_numeric, value_unit, value_text |
| Condition | clinical_status, verification_status, condition_code, condition_name, patient_id, encounter_id, onset_at, recorded_at |

History tables also have `valid_from`, `valid_to`, `is_current`, `silver_loaded_at` and `pipeline_run_id`.

### Gold (`07_gold_views`)
| View | What it shows |
|---|---|
| `dim_patient` | one row per patient with name, age, age group and location |
| `fact_encounter` | one row per encounter with duration and the patient's gender and age group |
| `fact_observation` | one row per observation with value, unit and patient attributes |
| `fact_condition` | one row per diagnosis |
| `vw_patient_demographics` | patients by gender and age group |
| `vw_encounters_by_status` | encounters, patients and average duration by status and class |
| `vw_top_conditions` | most frequent conditions |
| `vw_observation_stats` | count, average, min and max per observation type |
| `vw_ingestion_audit` | API calls, records received and timestamps per resource and day |

### How the Gold tables relate

![Data model](data_model.png)

Keys come from the FHIR references (`subject.reference = Patient/<id>`, `encounter.reference = Encounter/<id>`). The fact views use LEFT JOINs to `dim_patient`, and `patient_in_dataset` shows whether the referenced patient was part of the extracted days.

Every row can be traced back: Gold, then Silver (`resource_id`, `valid_from`), then Bronze (`raw_file_path`, `record_hash`), then the Raw file, then `api_call_log` (`api_url_or_params`, `api_called_at`, `saved_at`).

---

## 4. Pipeline

![Pipeline](pipeline.png)

The Databricks Job `fhir_medallion_pipeline` is created by `09_create_job` and exported to `pipeline/job_definition.json`. It has ten tasks, each waiting for the one before it: land the raw files, load Bronze for Patient, Encounter, Observation and Condition in that order, build Silver in the same order, then create the Gold views.

- The order comes from `RESOURCES` in `00_config`, not from the tasks themselves.
- Every task receives the Job's run id as `pipeline_run_id`, so `pipeline_run_log` shows which run did what.
- Every step is safe to re-run, because it only processes files and records it has not seen.

**What the Job does not do:** the API calls themselves are not part of the Job (see Limitations, point 1). The Job starts from the files that the extraction step has delivered.

---

## 5. How to run

1. Run `01_setup` once.
2. Run `extract/fhir_extract_colab.py` (settings at the top: `DAYS_BACK`, `PAGE_SIZE`, `MAX_PAGES_PER_WINDOW`). It creates `fhir_raw_export.zip`.
3. Upload the zip to the volume `workspace.fhir_raw.api_responses`.
4. Run the Job `fhir_medallion_pipeline` (create it first with `09_create_job` if needed).
5. Optional: run `08_scd2_test` once to see SCD Type 2 on a simulated change.

---

## 6. Results of my run

First load: the days 2026-12-03 and 2026-12-04, 100 records per page, at most 5 pages per resource and day.

| Resource | API pages | Records received | Bronze rows | Silver current rows |
|---|---|---|---|---|
| Patient | 10 | 1,000 | 1,000 | 1,000 |
| Encounter | 7 | 656 | 656 | 582 |
| Observation | 10 | 988 | 988 | 988 |
| Condition | 7 | 645 | 645 | 645 |

- Running the Bronze and Silver loads a second time added 0 rows, which shows the loads are incremental.
- The Job ran all 10 tasks successfully in 2 minutes 32 seconds.
- **Bug I hit and fixed:** my first Bronze load wrote 0 rows because Spark read each JSON file line by line instead of as one document. Reading the files as whole files (`binaryFile`) fixed it.
- **TODO (fill in from the Encounter check, then delete the other option):** Encounter has fewer Silver rows (582) than received records (656). Either the same encounters came back more than once and Silver kept one copy of each, or the same encounter appeared on both days unchanged, so SCD2 added no new version.

**SCD Type 2 check.** No real record changed between the two days, so I tested the logic with one simulated change in `08_scd2_test`: Patient `933794` changed family name from `Thompson` to `Thompson-Updated`. The history table then held both versions, the old one with `valid_to` set and `is_current = false`, the new one current. The simulated row is labelled (`raw_file_path = 'SIMULATED/scd2_test'`, `pipeline_run_id = 'scd2_test'`).

**TODO (fill in after the second daily load, or delete this block):** second daily load for `<date>`: `<rows loaded per resource>`, real expired versions found: `<number>`.

---

## 7. Requirements checklist

| Requirement in the assignment | Where it is met |
|---|---|
| Databricks or Fabric | Databricks (free tier is allowed) |
| Git repository | this repository |
| Patient, Encounter, Observation, Condition | `RESOURCES` in `00_config`, all layers |
| 2-3 days incrementally, with pagination | `extract/fhir_extract_colab.py`, `api_call_log`, `vw_ingestion_audit` |
| JSON stored as received | Raw volume, `page_NNNN.json` |
| Delta tables in Bronze | `03_bronze_load` |
| `extraction_timestamp`, `api_url_or_params` | Bronze columns, carried to Silver |
| Track when the API was called and when data was saved | `api_called_at`, `saved_at` in `api_call_log`; `pipeline_run_log` |
| SCD Type 2 | `05_silver_build`, `*_history` tables, `08_scd2_test` |
| Raw bucketed by date, folder per object | `<Resource>/load_date=.../` |
| Silver: clean and deduplicate | `05_silver_build` |
| Gold: reporting views | `07_gold_views` |
| Pipeline in order Patient, Encounter, Observation, Condition, with transformation, metadata logging and loading | Job `fhir_medallion_pipeline` and `pipeline/job_definition.json` |
| Metadata and versioning on tables | metadata columns, `valid_from`/`valid_to`/`is_current`, run logs |
| Modular, no hardcoding | `00_config`, parameterised notebooks |
| Documentation of pipeline and table relationships | this file and the three diagrams |
| Optional: XML | not done |
| Optional: Power BI report | not done |

---

## 8. Limitations

1. **The API extraction does not run inside Databricks.** From my Databricks workspace, `hapi.fhir.org` could not be reached (DNS lookup failed, screenshot `01_connectivity_blocked.png`), because outbound internet is restricted. I ran the extraction script in Google Colab and uploaded its output. Everything after that runs in Databricks. In a workspace with open internet access, the same script could be the first task of the Job.
2. **The 2-3 days are two daily windows, fetched in one run.** The extractor does not store a "last synced" time between runs. Re-running the same window would fetch the same data again, and the Bronze load would skip the files it already has.
3. **Page cap.** At most 5 pages of 100 records per resource per day, to stay within free compute limits. Busy days are a sample, not every update.
4. **SCD Type 2 on real data.** The logic is tested with a simulated change (see section 6), not with a real change in the source.
5. **Partial referential coverage.** Resources are extracted by update date, so many encounters, observations and conditions refer to patients that were not in the extract (`patient_in_dataset = false`).
6. **Test data.** The HAPI server holds public test data that changes constantly, so counts differ between runs.
7. The Job refers to notebooks by workspace path (`/Users/<user>/fhir_assignment/`), so the path must be changed to run it in another workspace.

## 9. What I would change for production

- Run the extraction inside the pipeline on a schedule, with a stored "last successful sync" time, and page until the server says there is nothing more.
- Add alerts and automatic retries for failed Job tasks.
- Add data-quality checks, for example that Bronze row counts match `api_call_log`.
- Replace the JSON-path extraction in Silver with a proper FHIR schema, so that unusual record shapes do not break it.
- Store Gold as tables instead of views for speed.
- Use a managed production workspace with proper access control. Real patient data would also need encryption, audit logging and compliance with privacy law.

## 10. Fabric to Databricks mapping

| In the assignment (Fabric) | What I used (Databricks) | Note |
|---|---|---|
| Lakehouse Files | Unity Catalog Volume | file storage by path |
| Lakehouse Tables | Unity Catalog Delta tables | equivalent |
| Spark notebooks | Databricks notebooks (PySpark and SQL, serverless) | equivalent |
| Dataflow Gen2 | PySpark in `05_silver_build` | the assignment allows Spark for Silver |
| Warehouse views | SQL views in `fhir_gold` | equivalent |
| Fabric Data Pipeline | Databricks Job | same task chaining and parameters |
