# Databricks notebook source
# MAGIC %md
# MAGIC # Bronze: ingest stock snapshots
# MAGIC Run on Databricks serverless compute to fetch daily bars from Yahoo Finance.
# MAGIC Add `yfinance==1.9.0` to the notebook environment (the bundle job includes it) and keep
# MAGIC `fetch_yahoo.py` alongside this notebook as a Python workspace file.
# MAGIC When run from the job, the batch ID is passed to Silver through the task value
# MAGIC `batch_id`; when run by hand, copy the printed batch ID into Silver.
# MAGIC Set `replay_batch_id` (job parameter `--replay_batch_id`) to reuse a saved snapshot and
# MAGIC skip the Yahoo download.

# COMMAND ----------
active_catalog, active_schema = spark.sql("SELECT current_catalog(), current_schema()").first()
dbutils.widgets.text("catalog", active_catalog)
dbutils.widgets.text("schema", active_schema)
dbutils.widgets.text("prefix", "stock_lab")
dbutils.widgets.text("symbols", "AAPL,MSFT,NVDA")
dbutils.widgets.text("start", "")
dbutils.widgets.text("end", "")
dbutils.widgets.text("replay_batch_id", "")

# COMMAND ----------
import re
from datetime import date, datetime, timedelta
from zoneinfo import ZoneInfo

from pyspark.sql import functions as F, types as T

catalog, schema, prefix = (dbutils.widgets.get(k).strip() for k in ("catalog", "schema", "prefix"))
if not all(re.fullmatch(r"[A-Za-z0-9_][A-Za-z0-9_-]*", x) for x in (catalog, schema, prefix)):
    raise ValueError("Use letters, digits, underscores, or hyphens for catalog, schema, and prefix.")
if catalog.lower() in {"hive_metastore", "spark_catalog"}:
    raise ValueError("Set the catalog widget to a writable Unity Catalog catalog from Catalog Explorer.")
bronze = f"`{catalog}`.`{schema}`.{prefix}_bronze"

# COMMAND ----------
# Replay: reuse a saved Bronze snapshot without calling Yahoo. Verify it exists, hand its ID
# to Silver through the task value, and stop this notebook.
replay_batch_id = dbutils.widgets.get("replay_batch_id").strip()
if replay_batch_id:
    if not re.fullmatch(r"[0-9a-f]{64}", replay_batch_id):
        raise ValueError("replay_batch_id must be the 64-character lowercase hex ID from Bronze.")
    if not spark.catalog.tableExists(f"{catalog}.{schema}.{prefix}_bronze"):
        raise ValueError(f"Bronze table {bronze} does not exist; run Bronze once before replaying.")
    saved = spark.table(bronze).where(F.col("batch_id") == replay_batch_id)
    if not saved.take(1):
        raise ValueError(f"Bronze batch {replay_batch_id} was not found in {bronze}.")
    dbutils.jobs.taskValues.set(key="batch_id", value=replay_batch_id)
    print(f"Replaying saved Bronze batch {replay_batch_id}: Yahoo download skipped.")
    display(saved.select("source", "symbol", "requested_from", "requested_to_exclusive", "fetched_at")
            .orderBy("symbol"))
    dbutils.notebook.exit(f"replay {replay_batch_id}")

# COMMAND ----------
page_fields = ("batch_id", "source", "symbol", "bar_interval", "requested_from",
               "requested_to_exclusive", "fetched_at", "payload")
page_schema = T.StructType([T.StructField(name, T.StringType()) for name in page_fields])

symbols = sorted({value.strip().upper() for value in dbutils.widgets.get("symbols").split(",")
                  if value.strip()})
if not symbols or any(not re.fullmatch(r"[A-Z0-9.^=_-]+", symbol) or symbol == "__DQ_TEST__"
                      for symbol in symbols):
    raise ValueError("Set symbols to a comma-separated list of Yahoo tickers, e.g. AAPL,MSFT,NVDA.")

today = datetime.now(ZoneInfo("America/New_York")).date()
start_arg, end_arg = (dbutils.widgets.get(name).strip() for name in ("start", "end"))
try:
    end = date.fromisoformat(end_arg) if end_arg else today
    start = date.fromisoformat(start_arg) if start_arg else end - timedelta(days=90)
except ValueError as exc:
    raise ValueError("Use YYYY-MM-DD for start and end, or leave them blank.") from exc
if not start < end <= today:
    raise ValueError("Require start < end <= today's New York date. The end date is exclusive.")

try:
    import yfinance as yf
except ModuleNotFoundError as exc:
    raise RuntimeError("Add yfinance==1.9.0 in Bronze's Environment pane and click Apply.") from exc
# fetch_yahoo.py sits next to this notebook in the workspace folder.
from fetch_yahoo import fetch_pages

try:
    snapshots = fetch_pages(yf, symbols, start, end)
except Exception as exc:
    raise RuntimeError(
        f"Yahoo Finance download failed ({type(exc).__name__}: {exc}). "
        "Check the tickers and dates and confirm that your workspace can reach Yahoo. "
        "If Yahoo throttles the request, retry later."
    ) from exc
pages = spark.createDataFrame([tuple(page[name] for name in page_fields) for page in snapshots],
                              page_schema)

invalid_page = F.lit(False)
for name in page_fields:
    invalid_page = invalid_page | F.col(name).isNull() | (F.trim(F.col(name)) == "")
invalid_page = (invalid_page | (F.col("source") != "yahoo") |
                (F.col("bar_interval") != "1d") |
                ~F.col("symbol").rlike(r"^[A-Z0-9.^=_-]+$") |
                (F.col("symbol") == "__DQ_TEST__") |
                F.expr("""try_cast(requested_from AS DATE) IS NULL
                    OR try_cast(requested_to_exclusive AS DATE) IS NULL
                    OR try_cast(requested_from AS DATE) >= try_cast(requested_to_exclusive AS DATE)"""))
if pages.where(invalid_page).take(1):
    raise ValueError("Invalid Yahoo Finance snapshot metadata.")
batches = pages.select("batch_id").distinct().take(2)
if len(batches) != 1 or pages.groupBy("symbol").count().where("count > 1").take(1):
    raise ValueError("Expected one batch ID and one snapshot per ticker.")
batch_id = batches[0]["batch_id"]

# COMMAND ----------
# MAGIC %md
# MAGIC ## Save the snapshot
# MAGIC Identical downloads get the same batch ID. The insert-only `MERGE` keeps the first copy.

# COMMAND ----------
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {bronze} (
  batch_id STRING NOT NULL, source STRING NOT NULL, symbol STRING NOT NULL,
  bar_interval STRING NOT NULL, requested_from STRING NOT NULL, requested_to_exclusive STRING NOT NULL,
  fetched_at STRING NOT NULL, payload STRING NOT NULL
) USING DELTA
""")
pages.createOrReplaceTempView("lab_input_pages")
spark.sql(f"""
  MERGE INTO {bronze} t USING lab_input_pages s
  ON t.batch_id = s.batch_id AND t.source = s.source AND t.symbol = s.symbol
  WHEN NOT MATCHED THEN INSERT *
""")
# Hand the batch ID to the next task. Silver reads this task value when `batch_id` is blank.
dbutils.jobs.taskValues.set(key="batch_id", value=batch_id)
print(f"Bronze batch ID for Silver: {batch_id}")
print(f"Settings: catalog={catalog} schema={schema} prefix={prefix} symbols={','.join(symbols)} "
      f"start={start} end(exclusive)={end}")
display(spark.table(bronze).where(F.col("batch_id") == batch_id)
        .select("source", "symbol", "requested_from", "requested_to_exclusive", "fetched_at").orderBy("symbol"))
