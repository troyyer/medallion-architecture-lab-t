# Databricks notebook source
# MAGIC %md
# MAGIC # Silver: validate daily bars
# MAGIC Use the same catalog, schema, and prefix as Bronze. Set `batch_id` to the value printed by
# MAGIC Bronze; in the bundle job it is read from Bronze's task value automatically. Rerun Silver
# MAGIC with the same ID to replay the snapshot from the Bronze Delta table without calling Yahoo.
# MAGIC
# MAGIC Quality rules, in order: baseline row checks, weekend session, fractional volume, then
# MAGIC conflicts among the remaining bars. Accepted zero-volume bars stay in Silver with a warning.

# COMMAND ----------
active_catalog, active_schema = spark.sql("SELECT current_catalog(), current_schema()").first()
dbutils.widgets.text("catalog", active_catalog)
dbutils.widgets.text("schema", active_schema)
dbutils.widgets.text("prefix", "stock_lab")
dbutils.widgets.text("batch_id", "")
dbutils.widgets.dropdown("inject_bad_bar", "yes", ["yes", "no"])
dbutils.widgets.dropdown("run_storage_lab", "no", ["yes", "no"])

# COMMAND ----------
import os
import re
import sys

from pyspark.sql import functions as F

# Shared validation and crossover logic. In the Databricks bundle the module is
# lib/bar_quality.py next to the notebook under the workspace root ("/Workspace/..."); when the
# notebooks sit at the repository root, it is medallion_arch_trial/notebooks/lib/bar_quality.py.
_notebook_path = (
    dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
)
for _root in ("/Workspace", ""):
    for _lib in (
        os.path.join(os.path.dirname(_root + _notebook_path), "lib"),
        os.path.join(os.path.dirname(_root + _notebook_path), "medallion_arch_trial", "notebooks", "lib"),
    ):
        if os.path.isdir(_lib) and _lib not in sys.path:
            sys.path.insert(0, _lib)
import bar_quality as q  # noqa: E402


catalog, schema, prefix = (dbutils.widgets.get(k).strip() for k in ("catalog", "schema", "prefix"))
if not all(re.fullmatch(r"[A-Za-z0-9_][A-Za-z0-9_-]*", x) for x in (catalog, schema, prefix)):
    raise ValueError("Use letters, digits, underscores, or hyphens for catalog, schema, and prefix.")
if catalog.lower() in {"hive_metastore", "spark_catalog"}:
    raise ValueError("Set the catalog widget to the Unity Catalog catalog used in Bronze.")

def table(suffix):
    return f"`{catalog}`.`{schema}`.`{prefix}_{suffix}`"

bronze, silver, quarantine = (table(s) for s in ("bronze", "silver", "quarantine"))
batch_id = dbutils.widgets.get("batch_id").strip()
if not batch_id:
    # Driver/job handoff: Bronze writes the batch ID as its task value.
    try:
        batch_id = str(dbutils.jobs.taskValues.get(taskKey="bronze", key="batch_id")).strip()
    except Exception:
        batch_id = ""
if not batch_id:
    raise ValueError("Set the batch_id widget to the ID printed by Bronze.")
inject_bad_bar = dbutils.widgets.get("inject_bad_bar") == "yes"
if not spark.catalog.tableExists(bronze):
    raise ValueError(f"Run Bronze first with these settings: {bronze}")
batch = spark.table(bronze).where(F.col("batch_id") == batch_id)
if not batch.take(1):
    raise ValueError(f"Batch {batch_id!r} not found in {bronze}. Copy the ID printed by Bronze.")
print(f"Processing Bronze batch {batch_id}")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Classify and quarantine
# MAGIC Collapse exact duplicates. Reject malformed records, dates outside the requested range,
# MAGIC invalid OHLCV, weekend Yahoo `1d` sessions, and fractional-volume Yahoo `1d` bars.
# MAGIC Detect competing valid values for the same key in the batch. One reason per rejected row.
# MAGIC The optional negative-volume probe leaves Bronze unchanged.

# COMMAND ----------
bars = q.parse_bars(batch)
if inject_bad_bar:
    probe = batch.orderBy("source", "symbol").limit(1).select(
        "source", F.lit("__DQ_TEST__").alias("symbol"), "bar_interval",
        "requested_from", "requested_to_exclusive",
        F.lit(False).alias("missing_record"),
        F.date_format(F.col("requested_from").cast("date"), "yyyy-MM-dd").alias("raw_date"),
        F.lit(100.0).alias("open"), F.lit(102.0).alias("high"), F.lit(99.0).alias("low"),
        F.lit(101.0).alias("close"), F.lit(-1.0).alias("volume"),
        F.col("requested_from").cast("date").alias("bar_date"),
    )
    bars = bars.unionByName(probe)

classified = q.classify(bars)
accepted = q.accepted_bars(classified)
rejected = q.rejected_bars(classified, batch_id)
warnings = q.warning_counts(classified)

display(accepted.groupBy("source", "symbol").count().orderBy("source", "symbol"))
display(rejected.groupBy("reject_reason").count().orderBy("reject_reason"))
print(f"Batch {batch_id} warning counts: {warnings}")
missing_symbols = batch.select("source", "symbol").distinct().join(
    accepted.select("source", "symbol").distinct(), ["source", "symbol"], "left_anti"
).take(10)
if missing_symbols:
    print("No valid rows for:", [(row.source, row.symbol) for row in missing_symbols])
if inject_bad_bar:
    assert rejected.where("symbol = '__DQ_TEST__' AND reject_reason = 'invalid_ohlcv'").take(1)

# COMMAND ----------
# MAGIC %md
# MAGIC ## Write managed Delta tables
# MAGIC A `MERGE` keeps one row per bar key in this single-writer lab. Delta's `NOT NULL` and
# MAGIC `CHECK` constraints protect Silver even if a writer skips the validation above.
# MAGIC Replaying an older batch can restore older values for overlapping keys.

# COMMAND ----------
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {quarantine} (
  source STRING, symbol STRING, bar_interval STRING, bar_date DATE,
  open DOUBLE, high DOUBLE, low DOUBLE, close DOUBLE, volume DOUBLE,
  raw_date STRING, reject_reason STRING, batch_id STRING
) USING DELTA
""")
rejected.createOrReplaceTempView("lab_rejected_bars")
spark.sql(f"""
  INSERT INTO {quarantine} REPLACE WHERE batch_id = :batch
  SELECT * FROM lab_rejected_bars
""", args={"batch": batch_id})

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {silver} (
  source STRING NOT NULL, symbol STRING NOT NULL, bar_interval STRING NOT NULL,
  bar_date DATE NOT NULL, open DOUBLE NOT NULL, high DOUBLE NOT NULL,
  low DOUBLE NOT NULL, close DOUBLE NOT NULL, volume DOUBLE NOT NULL
) USING DELTA
""")
properties = {row.key.lower() for row in spark.sql(f"SHOW TBLPROPERTIES {silver}").collect()}
if "delta.constraints.valid_ohlcv" not in properties:
    spark.sql(f"ALTER TABLE {silver} ADD CONSTRAINT valid_ohlcv CHECK ({q.VALID_OHLCV})")

accepted.createOrReplaceTempView("lab_accepted_bars")
match = " AND ".join(f"t.`{name}` = s.`{name}`" for name in q.KEY)
spark.sql(f"""
  MERGE INTO {silver} t USING lab_accepted_bars s ON {match}
  WHEN MATCHED THEN UPDATE SET *
  WHEN NOT MATCHED THEN INSERT *
""")
stored = spark.table(silver)
assert not stored.groupBy(*q.KEY).count().where("count > 1").take(1)
assert not stored.where("symbol = '__DQ_TEST__'").take(1)
print(f"Silver rows across all batches: {stored.count()}")
print(f"Batch {batch_id}: accepted {accepted.count()} rows, quarantined {rejected.count()} rows, "
      f"warnings {warnings}")

if inject_bad_bar:
    try:
        spark.sql(f"""
          INSERT INTO {silver}
          VALUES ('constraint_test', '__DQ_TEST__', '1d', DATE '2025-01-30', 100, 102, 99, 101, -1)
        """)
    except Exception as exc:
        error = str(exc).lower()
        if "valid_ohlcv" not in error or not any(word in error for word in ("violated", "violation")):
            raise
        print("Delta rejected the direct write: valid_ohlcv.")
    else:
        spark.sql(f"DELETE FROM {silver} WHERE source = 'constraint_test' AND symbol = '__DQ_TEST__'")
        raise AssertionError("The Delta CHECK did not reject the negative volume.")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Optional: compare layouts
# MAGIC Set `run_storage_lab` to `yes` to rebuild two dedicated benchmark tables from the
# MAGIC current batch's accepted bars. Compare monthly partitioning with an unpartitioned
# MAGIC table before and after `OPTIMIZE`. The sample is too small to measure query speed.

# COMMAND ----------
if dbutils.widgets.get("run_storage_lab") == "yes":
    snapshot = stored.join(accepted.select(*q.KEY), list(q.KEY), "left_semi").select(*q.COLUMNS).withColumn(
        "bar_month", F.trunc("bar_date", "month")
    )
    month = snapshot.agg(F.min("bar_month")).first()[0]
    if month is None:
        raise ValueError("Storage comparison needs at least one accepted bar.")
    plain, partitioned = table("bench_plain"), table("bench_month")
    scratch_ddl = """
        source STRING, symbol STRING, bar_interval STRING, bar_date DATE,
        open DOUBLE, high DOUBLE, low DOUBLE, close DOUBLE, volume DOUBLE, bar_month DATE
    """
    split = F.pmod(F.xxhash64(*q.KEY), F.lit(4))
    for target, partition in ((plain, ""), (partitioned, "PARTITIONED BY (bar_month)")):
        spark.sql(f"DROP TABLE IF EXISTS {target}")
        spark.sql(f"CREATE TABLE {target} ({scratch_ddl}) USING DELTA {partition}")
        for bucket in range(4):
            chunk = snapshot.where(split == bucket)
            if chunk.take(1):
                chunk.write.mode("append").saveAsTable(target)

    def layout(target, label):
        detail = spark.sql(f"DESCRIBE DETAIL {target}").first()
        return label, detail.numFiles, detail.sizeInBytes

    def assert_same_rows(left, right):
        assert not left.exceptAll(right).take(1)
        assert not right.exceptAll(left).take(1)

    stats = [layout(plain, "unpartitioned before OPTIMIZE"),
             layout(partitioned, "partitioned by month")]
    assert_same_rows(snapshot, spark.table(partitioned).select(*snapshot.columns))
    assert_same_rows(snapshot, spark.table(plain).select(*snapshot.columns))
    display(spark.sql(f"OPTIMIZE {plain}"))
    stats.append(layout(plain, "unpartitioned after OPTIMIZE"))
    assert_same_rows(snapshot, spark.table(plain).select(*snapshot.columns))
    display(spark.createDataFrame(stats, "layout string, active_files long, size_bytes long"))

    for target in (plain, partitioned):
        print(f"Physical plan for the same month filter on {target}")
        spark.table(target).where(F.col("bar_month") == month).groupBy(
            "source", "symbol", "bar_date"
        ).agg(F.sum("volume").alias("daily_volume")).explain("formatted")
