# Databricks notebook source
# MAGIC %md
# MAGIC # Inline Spark checks (synthetic rows, separate from the live tables)
# MAGIC Demonstrates the Silver rules and the Gold crossover calculation on constructed rows using
# MAGIC the same `lib/bar_quality.py` code as Silver and Gold. Nothing here reads or writes the
# MAGIC published tables. The same checks run locally with `python scripts/run_checks.py`.

# COMMAND ----------
import json
import os
import sys
from datetime import date, timedelta

from pyspark.sql import functions as F, types as T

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
import bar_quality as q

BATCH_SCHEMA = T.StructType([
    T.StructField("batch_id", T.StringType(), False),
    T.StructField("symbol", T.StringType(), False),
    T.StructField("requested_from", T.StringType(), False),
    T.StructField("requested_to_exclusive", T.StringType(), False),
    T.StructField("payload", T.StringType(), False),
])
SILVER_SCHEMA = T.StructType([
    T.StructField("source", T.StringType(), False),
    T.StructField("symbol", T.StringType(), False),
    T.StructField("bar_interval", T.StringType(), False),
    T.StructField("bar_date", T.DateType(), False),
    T.StructField("open", T.DoubleType(), False),
    T.StructField("high", T.DoubleType(), False),
    T.StructField("low", T.DoubleType(), False),
    T.StructField("close", T.DoubleType(), False),
    T.StructField("volume", T.DoubleType(), False),
])


def bar(day, volume, close=100.0):
    return {"date": day, "open": close, "high": close + 1.0, "low": close - 1.0, "close": close, "volume": volume}


def silver_batch(bars, start="2024-01-01", end="2024-12-31"):
    batch = spark.createDataFrame([("inline-1", "AAPL", start, end, json.dumps(bars))], BATCH_SCHEMA)
    return q.classify(q.parse_bars(batch.selectExpr(
        "'yahoo' AS source", "symbol", "'1d' AS bar_interval", "requested_from",
        "requested_to_exclusive", "payload",
    )))


def weekdays(start, n):
    days, d = [], start
    while len(days) < n:
        if d.weekday() < 5:
            days.append(d)
        d += timedelta(days=1)
    return days


# COMMAND ----------
# MAGIC %md
# MAGIC ## Silver: weekend with fractional volume, weekday fractional volume, zero volume

# COMMAND ----------
classified = silver_batch([
    bar("2024-01-05", 1000.0),    # Friday, valid baseline bar
    bar("2024-01-06", 10.5),      # Saturday + fractional volume -> weekend_session only
    bar("2024-01-08", 1200.25),   # Monday + fractional volume -> fractional_volume
    bar("2024-01-09", 1200.0),    # whole-valued double -> accepted
    bar("2024-01-10", 0.0),       # zero volume -> accepted + zero_volume warning
])
display(classified.orderBy("bar_date").select("symbol", "bar_date", "volume", "reject_reason", "warning_reason"))
accepted = q.accepted_bars(classified)
display(accepted.orderBy("bar_date"))
print("warning_counts:", q.warning_counts(classified))

# COMMAND ----------
# MAGIC %md
# MAGIC ## Gold: the accepted zero-volume bar is still one session and adds zero volume

# COMMAND ----------
display(q.monthly_summary(accepted))

# COMMAND ----------
# MAGIC %md
# MAGIC ## Order of checks: baseline before new rules, conflicts among remaining rows

# COMMAND ----------
edge = silver_batch([
    bar("2024-01-13", -5.5),      # Saturday, negative volume -> invalid_ohlcv (baseline first)
    bar("2024-01-16", 100.0),
    bar("2024-01-16", 200.0),     # two valid versions -> conflicting_bar_key
    bar("2024-01-17", 0.0),
    bar("2024-01-17", 0.5),       # zero-volume accepted + fractional rejected, no conflict
])
display(edge.orderBy("bar_date", "volume").select("bar_date", "volume", "reject_reason", "warning_reason"))
print("warning_counts (edge):", q.warning_counts(edge))

# COMMAND ----------
# MAGIC %md
# MAGIC ## Gold crossovers: golden and death cross, warm-up, same side, equality

# COMMAND ----------
closes = [float(c) for c in range(101, 301)] + [float(c) for c in range(299, 99, -1)] + [
    float(c) for c in range(101, 301)
]
days = weekdays(date(2020, 1, 6), len(closes))
synthetic = spark.createDataFrame(
    [("yahoo", "SYNTH", "1d", day, c, c + 1.0, c - 1.0, c, 100.0) for day, c in zip(days, closes)],
    SILVER_SCHEMA,
)
views = q.session_views(synthetic)
events = q.crossover_events(synthetic).orderBy("bar_date")
display(events)
event_dates = [r["bar_date"] for r in events.collect()]
show_sessions = event_dates + [days[days.index(d) + 1] for d in event_dates] + days[199:202]
display(
    views.where(F.col("bar_date").isin(show_sessions)).orderBy("session_number")
    .select("session_number", "bar_date", "close", "sma_50", "sma_200", "prev_sma_50", "prev_sma_200", "signal_type")
)

# COMMAND ----------
# MAGIC %md
# MAGIC Equality on the current session does not signal; the next strictly-above session does.

# COMMAND ----------
eq_closes = [100.0] * 200 + [100.0, 300.0]
eq_days = weekdays(date(2020, 1, 6), len(eq_closes))
eq_synthetic = spark.createDataFrame(
    [("yahoo", "EQ", "1d", day, c, c + 1.0, c - 1.0, c, 100.0) for day, c in zip(eq_days, eq_closes)],
    SILVER_SCHEMA,
)
display(
    q.session_views(eq_synthetic).where("session_number >= 200").orderBy("session_number")
    .select("session_number", "bar_date", "close", "sma_50", "sma_200", "prev_sma_50", "prev_sma_200", "signal_type")
)
