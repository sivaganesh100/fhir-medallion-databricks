# Databricks notebook source
# MAGIC %run ./00_config

# COMMAND ----------

dbutils.widgets.text("resource_type", "Patient")
dbutils.widgets.text("pipeline_run_id", "")

RESOURCE = dbutils.widgets.get("resource_type").strip()
assert RESOURCE in RESOURCES, f"resource_type must be one of {RESOURCES}"
PIPELINE_RUN_ID = dbutils.widgets.get("pipeline_run_id").strip() or ("manual_" + uuid.uuid4().hex[:8])
BRONZE_TABLE = tbl("bronze", RESOURCE.lower())
print("Loading", RESOURCE, "into", BRONZE_TABLE, "| pipeline_run_id:", PIPELINE_RUN_ID)

# COMMAND ----------

from pyspark.sql import functions as F, types as T

started_at = now_utc()
raw_glob = f"{RAW_ROOT}/{RESOURCE}/load_date=*/run_id=*/page_*.json"

# 1) Read each raw page file as ONE whole text value (binaryFile = whole file), keeping its path
pages = (spark.read.format("binaryFile").load(raw_glob)
         .select(F.col("content").cast("string").alias("bundle_json"),
                 F.regexp_extract(F.col("path"), rf"{RAW_VOLUME}/(.*)$", 1).alias("raw_file_path")))
print("page files found:", pages.count())

# 2) Skip files already loaded earlier (makes re-runs safe = incremental)
if spark.catalog.tableExists(BRONZE_TABLE):
    already = spark.table(BRONZE_TABLE).select("raw_file_path").distinct()
    pages = pages.join(already, "raw_file_path", "left_anti")

# 3) Split each page (a FHIR "Bundle") into one row per record; keep each record's JSON
bundle_schema = T.StructType([
    T.StructField("id", T.StringType()),
    T.StructField("entry", T.ArrayType(T.StructType([
        T.StructField("fullUrl", T.StringType()),
        T.StructField("resource", T.StringType()),
    ]))),
])
records = (pages
    .withColumn("b", F.from_json("bundle_json", bundle_schema))
    .select("raw_file_path", F.col("b.id").alias("bundle_id"), F.explode("b.entry").alias("e"))
    .select("raw_file_path", "bundle_id",
            F.col("e.fullUrl").alias("full_url"),
            F.col("e.resource").alias("resource_json"))
    .withColumn("resource_type", F.get_json_object("resource_json", "$.resourceType"))
    .filter(F.col("resource_type") == RESOURCE)
    .withColumn("resource_id", F.get_json_object("resource_json", "$.id"))
    .withColumn("version_id", F.get_json_object("resource_json", "$.meta.versionId"))
    .withColumn("source_last_updated", F.to_timestamp(F.get_json_object("resource_json", "$.meta.lastUpdated")))
    .withColumn("load_date", F.to_date(F.regexp_extract("raw_file_path", r"load_date=(\d{4}-\d{2}-\d{2})", 1)))
    .withColumn("source_run_id", F.regexp_extract("raw_file_path", r"run_id=([^/]+)", 1))
    .withColumn("page_number", F.regexp_extract("raw_file_path", r"page_(\d+)\.json", 1).cast("int"))
    .withColumn("record_hash", F.sha2(F.col("resource_json"), 256)))

# 4) Add the required metadata columns from the API call log
log = (spark.table(tbl("meta", "api_call_log"))
       .select("raw_file_path",
               F.col("api_called_at").alias("extraction_timestamp"),
               "api_url_or_params",
               F.col("saved_at").alias("raw_saved_at")))

bronze_df = (records.join(log, "raw_file_path", "left")
    .withColumn("bronze_loaded_at", F.current_timestamp())
    .withColumn("pipeline_run_id", F.lit(PIPELINE_RUN_ID))
    .select("resource_type", "resource_id", "version_id", "source_last_updated", "record_hash",
            "resource_json", "full_url", "bundle_id", "load_date", "source_run_id", "page_number",
            "raw_file_path", "extraction_timestamp", "api_url_or_params", "raw_saved_at",
            "bronze_loaded_at", "pipeline_run_id"))

# 5) Save as a Delta table (append)
rows_written = bronze_df.count()
if rows_written > 0:
    bronze_df.write.format("delta").mode("append").option("mergeSchema", "true").saveAsTable(BRONZE_TABLE)

# 6) Log this step in pipeline_run_log
log_row = [(PIPELINE_RUN_ID, f"bronze_{RESOURCE}", "bronze", RESOURCE, started_at, now_utc(),
            rows_written, rows_written, "SUCCESS", f"appended {rows_written} rows to {BRONZE_TABLE}")]
spark.createDataFrame(log_row, schema=spark.table(tbl("meta", "pipeline_run_log")).schema) \
     .write.mode("append").saveAsTable(tbl("meta", "pipeline_run_log"))
print(f"{RESOURCE}: appended {rows_written} new rows to {BRONZE_TABLE}")

# COMMAND ----------

display(spark.sql(f"""
SELECT load_date, COUNT(*) AS records, COUNT(DISTINCT resource_id) AS distinct_ids,
       MIN(extraction_timestamp) AS first_api_call, MAX(bronze_loaded_at) AS loaded_at
FROM {BRONZE_TABLE} GROUP BY load_date ORDER BY load_date
"""))
display(spark.table(BRONZE_TABLE).limit(5))