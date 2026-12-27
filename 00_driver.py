# Databricks notebook source
# MAGIC %md
# MAGIC # Driver: run Bronze -> Silver -> Gold in order
# MAGIC One entry point for the whole pipeline. The driver runs each notebook in this folder as a
# MAGIC child run with the same `catalog`, `schema`, and `prefix`. Bronze writes `batch_id` as a
# MAGIC task value; the driver reads it after Bronze succeeds and passes it to Silver explicitly.
# MAGIC If any stage raises, the driver stops and later stages do not run.
# MAGIC
# MAGIC Pass an existing `batch_id` to replay Bronze -> Silver -> Gold from the saved Bronze
# MAGIC snapshot without calling Yahoo.
# MAGIC
# MAGIC `inject_bad_bar` and `run_storage_lab` default to `no`; they are forwarded to Silver.
# MAGIC This notebook expects `yfinance==1.9.0` in its environment when Bronze downloads.

# COMMAND ----------
active_catalog, active_schema = spark.sql("SELECT current_catalog(), current_schema()").first()
dbutils.widgets.text("catalog", active_catalog)
dbutils.widgets.text("schema", active_schema)
dbutils.widgets.text("prefix", "stock_lab")
dbutils.widgets.text("symbols", "AAPL,MSFT,NVDA")
dbutils.widgets.text("start", "")
dbutils.widgets.text("end", "")
dbutils.widgets.text("batch_id", "")
dbutils.widgets.dropdown("inject_bad_bar", "no", ["no", "yes"])
dbutils.widgets.dropdown("run_storage_lab", "no", ["no", "yes"])

# COMMAND ----------
import json

from pyspark.sql import functions as F

catalog, schema, prefix = (dbutils.widgets.get(k).strip() for k in ("catalog", "schema", "prefix"))
common = {"catalog": catalog, "schema": schema, "prefix": prefix}
silver_table = f"`{catalog}`.`{schema}`.`{prefix}_silver`"

requested_batch = dbutils.widgets.get("batch_id").strip()
if requested_batch:
    # Replay from the saved Bronze snapshot: skip the Yahoo download.
    batch_id = requested_batch
    print(f"Replaying saved batch_id {batch_id} (Bronze download skipped).")
else:
    bronze_params = {
        **common,
        "symbols": dbutils.widgets.get("symbols"),
        "start": dbutils.widgets.get("start"),
        "end": dbutils.widgets.get("end"),
    }
    result = dbutils.notebook.run("./01_bronze", 0, bronze_params)
    try:
        batch_id = dbutils.jobs.taskValues.get(taskKey="bronze", key="batch_id")
    except Exception:
        batch_id = ""
    if not batch_id:
        # Fall back to the JSON result of the child run when task values are unavailable.
        batch_id = str((json.loads(result) if result else {}).get("batch_id", ""))
    if not batch_id:
        raise RuntimeError("Bronze did not produce a batch_id.")
    print(f"Bronze handed off batch_id {batch_id}.")

silver_params = {
    **common,
    "batch_id": batch_id,
    "inject_bad_bar": dbutils.widgets.get("inject_bad_bar"),
    "run_storage_lab": dbutils.widgets.get("run_storage_lab"),
}
dbutils.notebook.run("./02_silver", 0, silver_params)
print(f"Silver processed batch {batch_id}.")

dbutils.notebook.run("./03_gold", 0, common)
print(f"Gold rebuilt from {silver_table}.")

# Summary of the published tables for this run.
print(
    f"Run summary: catalog={catalog} schema={schema} prefix={prefix} batch_id={batch_id} "
    f"inject_bad_bar={silver_params['inject_bad_bar']} run_storage_lab={silver_params['run_storage_lab']}"
)
for suffix in ("bronze", "silver", "quarantine", "gold_monthly", "gold_crossovers"):
    name = f"`{catalog}`.`{schema}`.`{prefix}_{suffix}`"
    print(f"{suffix}: {spark.table(name).count()} rows")
display(spark.table(f"`{catalog}`.`{schema}`.`{prefix}_quarantine`")
        .where(F.col("batch_id") == batch_id).groupBy("reject_reason").count().orderBy("reject_reason"))
dbutils.notebook.exit(json.dumps({"batch_id": batch_id}))
