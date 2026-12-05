# Databricks notebook source
# MAGIC %run ./00_config

# COMMAND ----------

run_id = "manual_" + uuid.uuid4().hex[:8]
for r in RESOURCES:
    print("Running Silver build for", r, "...")
    dbutils.notebook.run("./05_silver_build", 900, {"resource_type": r, "pipeline_run_id": run_id})
    print("   finished", r)

display(spark.sql(f"""
SELECT step_name, rows_written AS versions_inserted, message
FROM {tbl('meta', 'pipeline_run_log')} WHERE run_id = '{run_id}' ORDER BY started_at"""))

parts = [f"""SELECT '{r}' AS resource,
                    COUNT(*) AS history_rows,
                    SUM(CASE WHEN is_current THEN 1 ELSE 0 END) AS current_rows,
                    COUNT(DISTINCT resource_id) AS distinct_ids,
                    COUNT(*) - COUNT(DISTINCT resource_id) AS older_versions_kept
             FROM {tbl('silver', r.lower() + '_history')}""" for r in RESOURCES]
display(spark.sql(" UNION ALL ".join(parts)))