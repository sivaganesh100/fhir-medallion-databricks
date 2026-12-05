# Databricks notebook source
# MAGIC %run ./00_config

# COMMAND ----------

# Runs 03_bronze_load once per data type, in the order required by the PDF,
# passing the data type in automatically (no box needed).
run_id = "manual_" + uuid.uuid4().hex[:8]

for r in RESOURCES:          # Patient, Encounter, Observation, Condition
    print("Running Bronze load for", r, "...")
    dbutils.notebook.run("./03_bronze_load", 600, {"resource_type": r, "pipeline_run_id": run_id})
    print("   finished", r)

# What each run added this time
display(spark.sql(f"""
SELECT step_name, rows_written, finished_at
FROM {tbl('meta', 'pipeline_run_log')}
WHERE run_id = '{run_id}'
ORDER BY started_at
"""))

# Total rows now in each Bronze table
display(spark.sql(f"""
SELECT 'patient' AS bronze_table, COUNT(*) AS total_rows FROM {tbl('bronze', 'patient')}
UNION ALL SELECT 'encounter',   COUNT(*) FROM {tbl('bronze', 'encounter')}
UNION ALL SELECT 'observation', COUNT(*) FROM {tbl('bronze', 'observation')}
UNION ALL SELECT 'condition',   COUNT(*) FROM {tbl('bronze', 'condition')}
"""))