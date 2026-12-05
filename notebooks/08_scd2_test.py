# Databricks notebook source
# MAGIC %run ./00_config

# COMMAND ----------

import json, hashlib

BRONZE = tbl("bronze", "patient")
HIST   = tbl("silver", "patient_history")

# 1) Pick one patient whose current Silver version matches a Bronze row and has a family name
pick = spark.sql(f"""
SELECT b.* FROM {BRONZE} b
JOIN {HIST} h ON h.resource_id = b.resource_id AND h.is_current = true AND h.record_hash = b.record_hash
WHERE get_json_object(b.resource_json, '$.name[0].family') IS NOT NULL
LIMIT 1""").first()
row = pick.asDict()

# 2) Change the family name and bump the FHIR version, like a real source update would
res = json.loads(row["resource_json"])
old_family = res["name"][0]["family"]
res["name"][0]["family"] = old_family + "-Updated"
meta = res.setdefault("meta", {})
v = str(meta.get("versionId", "1"))
meta["versionId"] = str(int(v) + 1) if v.isdigit() else v + "-test"
changed_at = now_utc()
meta["lastUpdated"] = changed_at.isoformat()
new_json = json.dumps(res, separators=(",", ":"))

# 3) Append it to Bronze as a new daily load, clearly labeled SIMULATED
row.update({
    "resource_json": new_json,
    "version_id": meta["versionId"],
    "source_last_updated": changed_at,
    "record_hash": hashlib.sha256(new_json.encode("utf-8")).hexdigest(),
    "load_date": changed_at.date(),
    "raw_file_path": "SIMULATED/scd2_test",
    "api_url_or_params": "SIMULATED change for SCD2 test (not from API)",
    "extraction_timestamp": changed_at,
    "raw_saved_at": changed_at,
    "bronze_loaded_at": changed_at,
    "pipeline_run_id": "scd2_test",
})
schema = spark.table(BRONZE).schema
spark.createDataFrame([tuple(row[f.name] for f in schema.fields)], schema=schema) \
     .write.mode("append").saveAsTable(BRONZE)

TEST_ID = row["resource_id"]
print(f"Simulated change for Patient {TEST_ID}: family name '{old_family}' -> '{old_family}-Updated'")

# COMMAND ----------

dbutils.notebook.run("./05_silver_build", 900, {"resource_type": "Patient", "pipeline_run_id": "scd2_test"})

display(spark.sql(f"""
SELECT resource_id, family_name, version_id, valid_from, valid_to, is_current, load_date
FROM {HIST} WHERE resource_id = '{TEST_ID}' ORDER BY valid_from"""))

display(spark.sql(f"""
SELECT COUNT(*) AS history_rows, SUM(CASE WHEN is_current THEN 1 ELSE 0 END) AS current_rows,
       COUNT(*) - COUNT(DISTINCT resource_id) AS older_versions_kept
FROM {HIST}"""))

# COMMAND ----------

