# Databricks notebook source
# MAGIC %md
# MAGIC # Gold: monthly stock summary and crossover signals
# MAGIC Use the same catalog, schema, and prefix as Silver. Both outputs are rebuilt from the
# MAGIC published Silver table only; quarantine never feeds Gold.
# MAGIC
# MAGIC * `<prefix>_gold_monthly`: one row per source, ticker, interval, and month.
# MAGIC * `<prefix>_gold_crossovers`: daily golden/death cross events from accepted closes.
# MAGIC   `sma_50`/`sma_200` are arithmetic means of `close` over the last 50/200 observed
# MAGIC   sessions (including the current bar). The first possible signal is the 201st session.

# COMMAND ----------
active_catalog, active_schema = spark.sql("SELECT current_catalog(), current_schema()").first()
dbutils.widgets.text("catalog", active_catalog)
dbutils.widgets.text("schema", active_schema)
dbutils.widgets.text("prefix", "stock_lab")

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
    raise ValueError("Set the catalog widget to the Unity Catalog catalog used in Silver.")

def table(suffix):
    return f"`{catalog}`.`{schema}`.`{prefix}_{suffix}`"

silver, gold, gold_crossovers = table("silver"), table("gold_monthly"), table("gold_crossovers")
if not spark.catalog.tableExists(silver):
    raise ValueError(f"Run Silver first with these settings: {silver}")
silver_rows = spark.table(silver)

# COMMAND ----------
# MAGIC %md
# MAGIC ## Monthly rollup
# MAGIC `close_change_pct` compares the first and last available closes in each month. It is
# MAGIC null when only one session is available. Months can be partial, and the change
# MAGIC does not include dividends. Zero-volume accepted bars count as observed sessions.

# COMMAND ----------
monthly = q.monthly_summary(silver_rows)
monthly.createOrReplaceTempView("lab_gold_monthly")
spark.sql(f"""
CREATE OR REPLACE TABLE {gold} USING DELTA AS
SELECT * FROM lab_gold_monthly
""")

summary = spark.table(gold)
covered = summary.agg({"observed_sessions": "sum"}).first()[0] or 0
assert covered == silver_rows.count(), "Gold session counts do not reconcile to Silver."
print(f"Gold monthly contains {summary.count()} rows covering {covered} Silver bars.")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Crossover signals
# MAGIC Compare each session with the previous observed session in the same series.
# MAGIC * `golden_cross`: previous `sma_50 <= sma_200` and current `sma_50 > sma_200`.
# MAGIC * `death_cross`: previous `sma_50 >= sma_200` and current `sma_50 < sma_200`.
# MAGIC Both averages must exist on both sessions; equality does not signal. The table is
# MAGIC always published, even when there are no events, and reruns are deterministic.

# COMMAND ----------
events = q.crossover_events(silver_rows).orderBy("source", "symbol", "bar_interval", "bar_date")
spark.sql(f"""
CREATE OR REPLACE TABLE {gold_crossovers} (
  source STRING NOT NULL, symbol STRING NOT NULL, bar_interval STRING NOT NULL,
  bar_date DATE NOT NULL, sma_50 DOUBLE NOT NULL, sma_200 DOUBLE NOT NULL,
  signal_type STRING NOT NULL
) USING DELTA
""")
events.createOrReplaceTempView("lab_gold_crossovers")
spark.sql(f"""
INSERT INTO {gold_crossovers}
SELECT * FROM lab_gold_crossovers
""")

published = spark.table(gold_crossovers)
bad_signal = published.where("signal_type NOT IN ('golden_cross', 'death_cross')")
assert not bad_signal.take(1), "Unexpected signal_type in Gold crossovers."
assert not published.groupBy("source", "symbol", "bar_interval", "bar_date").count().where("count > 1").take(1)
display(published.orderBy("source", "symbol", "bar_date"))
display(summary.orderBy("source", "symbol", "bar_month"))
print(f"Gold crossovers published with {published.count()} events.")
