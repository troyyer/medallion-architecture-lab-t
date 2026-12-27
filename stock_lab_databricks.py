# Databricks notebook source
# MAGIC %md
# MAGIC # Yahoo Finance stock bars with Spark and Delta Lake
# MAGIC One entry point runs the whole pipeline: `00_driver.py` runs Bronze, then Silver with the
# MAGIC `batch_id` Bronze produced, then Gold. The Databricks job in `resources/stock_pipeline.yml`
# MAGIC runs the same three notebooks with task dependencies.
# MAGIC
# MAGIC 1. `01_bronze.py`: fetch daily bars from Yahoo Finance into `<prefix>_bronze` and set the
# MAGIC    `batch_id` task value.
# MAGIC 2. `02_silver.py`: validate the batch (baseline checks, weekend session, fractional volume,
# MAGIC    conflicts), write rejects to `<prefix>_quarantine`, merge accepted bars including
# MAGIC    zero-volume bars into `<prefix>_silver`, and report the `zero_volume` warning count.
# MAGIC 3. `03_gold.py`: rebuild `<prefix>_gold_monthly` and `<prefix>_gold_crossovers` from Silver.
# MAGIC
# MAGIC Use the same catalog, schema, and prefix throughout. `04_inline_checks.py` exercises the
# MAGIC rules on synthetic rows, separate from the live tables. See `README.md` for setup.
