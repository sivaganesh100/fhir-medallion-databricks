# Databricks notebook source
# MAGIC %run ./00_config

# COMMAND ----------

dbutils.widgets.text("resource_type", "Patient")
dbutils.widgets.text("pipeline_run_id", "")

RESOURCE = dbutils.widgets.get("resource_type").strip()
assert RESOURCE in RESOURCES, f"resource_type must be one of {RESOURCES}"
PIPELINE_RUN_ID = dbutils.widgets.get("pipeline_run_id").strip() or ("manual_" + uuid.uuid4().hex[:8])

BRONZE_TABLE = tbl("bronze", RESOURCE.lower())
HIST_TABLE   = tbl("silver", f"{RESOURCE.lower()}_history")   # SCD2: all versions
CURRENT_VIEW = tbl("silver", RESOURCE.lower())                # current version only
WM_TABLE     = tbl("meta", "scd2_watermark")                  # remembers what was already processed
print("Silver build for", RESOURCE, "->", HIST_TABLE)

# COMMAND ----------

J = "resource_json"
def js(path):            # read one value from the record's JSON
    return f"get_json_object({J}, '{path}')"
def ref_id(path, prefix):  # "Patient/123" -> "123"
    return f"nullif(regexp_extract({js(path)}, '{prefix}/([^/]+)$', 1), '')"

FLATTEN = {
    "Patient": {
        "gender":       js("$.gender"),
        "birth_date":   f"try_cast({js('$.birthDate')} AS DATE)",
        "family_name":  js("$.name[0].family"),
        "given_name":   js("$.name[0].given[0]"),
        "is_active":    f"try_cast({js('$.active')} AS BOOLEAN)",
        "is_deceased":  f"try_cast({js('$.deceasedBoolean')} AS BOOLEAN)",
        "city":         js("$.address[0].city"),
        "state":        js("$.address[0].state"),
        "country":      js("$.address[0].country"),
    },
    "Encounter": {
        "status":         js("$.status"),
        "class_code":     f"coalesce({js('$.class.code')}, {js('$.class.display')})",
        "encounter_type": f"coalesce({js('$.type[0].text')}, {js('$.type[0].coding[0].display')})",
        "patient_id":     ref_id("$.subject.reference", "Patient"),
        "period_start":   f"try_cast({js('$.period.start')} AS TIMESTAMP)",
        "period_end":     f"try_cast({js('$.period.end')} AS TIMESTAMP)",
        "reason":         f"coalesce({js('$.reasonCode[0].text')}, {js('$.reasonCode[0].coding[0].display')})",
    },
    "Observation": {
        "status":         js("$.status"),
        "category":       f"coalesce({js('$.category[0].coding[0].code')}, {js('$.category[0].text')})",
        "obs_code":       js("$.code.coding[0].code"),
        "obs_name":       f"coalesce({js('$.code.text')}, {js('$.code.coding[0].display')})",
        "patient_id":     ref_id("$.subject.reference", "Patient"),
        "encounter_id":   ref_id("$.encounter.reference", "Encounter"),
        "effective_at":   f"try_cast(coalesce({js('$.effectiveDateTime')}, {js('$.effectivePeriod.start')}) AS TIMESTAMP)",
        "value_numeric":  f"try_cast({js('$.valueQuantity.value')} AS DOUBLE)",
        "value_unit":     f"coalesce({js('$.valueQuantity.unit')}, {js('$.valueQuantity.code')})",
        "value_text":     f"coalesce({js('$.valueString')}, {js('$.valueCodeableConcept.text')}, {js('$.valueCodeableConcept.coding[0].display')})",
    },
    "Condition": {
        "clinical_status":     js("$.clinicalStatus.coding[0].code"),
        "verification_status": js("$.verificationStatus.coding[0].code"),
        "condition_code":      js("$.code.coding[0].code"),
        "condition_name":      f"coalesce({js('$.code.text')}, {js('$.code.coding[0].display')})",
        "patient_id":          ref_id("$.subject.reference", "Patient"),
        "encounter_id":        ref_id("$.encounter.reference", "Encounter"),
        "onset_at":            f"try_cast({js('$.onsetDateTime')} AS TIMESTAMP)",
        "recorded_at":         f"try_cast({js('$.recordedDate')} AS TIMESTAMP)",
    },
}
print("Columns for", RESOURCE, ":", list(FLATTEN[RESOURCE].keys()))

# COMMAND ----------

from pyspark.sql import functions as F, Window as W

started_at = now_utc()
spark.sql(f"""CREATE TABLE IF NOT EXISTS {WM_TABLE}
              (resource_type STRING, last_bronze_loaded_at TIMESTAMP, updated_at TIMESTAMP)""")

# 1) Only Bronze rows not processed before (incremental), with a valid id (cleaning)
wm = spark.sql(f"SELECT max(last_bronze_loaded_at) AS wm FROM {WM_TABLE} WHERE resource_type = '{RESOURCE}'").first()["wm"]
bronze = spark.table(BRONZE_TABLE).filter(F.col("resource_id").isNotNull())
if wm is not None:
    bronze = bronze.filter(F.col("bronze_loaded_at") > F.lit(wm))
new_wm = bronze.agg(F.max("bronze_loaded_at")).first()[0]

# 2) Flatten JSON into columns + dedupe: keep the latest copy of each record per daily load
flat_cols = [F.expr(expr).alias(name) for name, expr in FLATTEN[RESOURCE].items()]
w = W.partitionBy("resource_id", "load_date").orderBy(F.col("source_last_updated").desc_nulls_last(),
                                                     F.col("extraction_timestamp").desc_nulls_last())
staged = (bronze.withColumn("rn", F.row_number().over(w)).filter("rn = 1")
          .select("resource_id", *flat_cols, "version_id", "source_last_updated", "record_hash",
                  "load_date", "extraction_timestamp", "api_url_or_params", "bronze_loaded_at")
          .withColumn("valid_from", F.coalesce("source_last_updated", "extraction_timestamp"))
          .withColumn("valid_to", F.lit(None).cast("timestamp"))
          .withColumn("is_current", F.lit(True))
          .withColumn("silver_loaded_at", F.current_timestamp())
          .withColumn("pipeline_run_id", F.lit(PIPELINE_RUN_ID)))

# 3) Create the SCD2 history table the first time (empty, same columns)
if not spark.catalog.tableExists(HIST_TABLE):
    staged.limit(0).write.format("delta").saveAsTable(HIST_TABLE)

# 4) SCD2: process each daily load in date order
inserted, expired = 0, 0
load_dates = [r["load_date"] for r in staged.select("load_date").distinct().orderBy("load_date").collect()]
for d in load_dates:
    staged.filter(F.col("load_date") == F.lit(d)).createOrReplaceTempView("scd_day")
    # new records, or records whose fingerprint differs from the current version
    changes = spark.sql(f"""
        SELECT s.* FROM scd_day s
        LEFT JOIN {HIST_TABLE} h ON h.resource_id = s.resource_id AND h.is_current = true
        WHERE h.resource_id IS NULL OR h.record_hash <> s.record_hash""")
    changes.createOrReplaceTempView("scd_changes")
    n = changes.count()
    # expire the old current version of changed records
    res = spark.sql(f"""
        MERGE INTO {HIST_TABLE} h
        USING scd_changes c
        ON h.resource_id = c.resource_id AND h.is_current = true
        WHEN MATCHED THEN UPDATE SET h.is_current = false, h.valid_to = c.valid_from""").collect()[0]
    expired += int(res["num_updated_rows"])
    # insert the new versions as current
    spark.table("scd_day").createOrReplaceTempView("scd_day2")
    spark.sql(f"""
        INSERT INTO {HIST_TABLE}
        SELECT s.* FROM scd_day2 s
        LEFT JOIN {HIST_TABLE} h ON h.resource_id = s.resource_id AND h.is_current = true
        WHERE h.resource_id IS NULL""")
    inserted += n
    print(f"load_date {d}: {n} new/changed records, {int(res['num_updated_rows'])} old versions expired")

# 5) Remember what was processed, so re-runs don't redo it
if new_wm is not None:
    spark.createDataFrame([(RESOURCE, new_wm, now_utc())],
        "resource_type string, last_bronze_loaded_at timestamp, updated_at timestamp").createOrReplaceTempView("wm_src")
    spark.sql(f"""MERGE INTO {WM_TABLE} t USING wm_src s ON t.resource_type = s.resource_type
                  WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *""")

# 6) Current-version view (one row per record = deduplicated Silver table)
spark.sql(f"""CREATE OR REPLACE VIEW {CURRENT_VIEW} AS
              SELECT * EXCEPT (valid_to, is_current) FROM {HIST_TABLE} WHERE is_current = true""")

# 7) Log the step
spark.createDataFrame([(PIPELINE_RUN_ID, f"silver_{RESOURCE}", "silver", RESOURCE, started_at, now_utc(),
                        None, inserted, "SUCCESS", f"inserted {inserted}, expired {expired}")],
                      schema=spark.table(tbl("meta", "pipeline_run_log")).schema) \
     .write.mode("append").saveAsTable(tbl("meta", "pipeline_run_log"))
print(f"{RESOURCE}: inserted {inserted} versions, expired {expired} old versions")

# COMMAND ----------

