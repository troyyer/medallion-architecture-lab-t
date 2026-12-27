"""Run the inline Spark checks on a local Spark and print each result as a table.

These checks use synthetic rows and the same ``bar_quality.py`` module as Silver and Gold.
They never read or write the live Delta tables.

Usage (from the ``medallion_arch_trial`` folder, with pyspark installed):
    python scripts/run_checks.py
"""

import json
import os
import sys
from datetime import date, timedelta

sys.path.insert(
    0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "notebooks", "lib")
)

from pyspark.sql import SparkSession, types as T  # noqa: E402

import bar_quality as q  # noqa: E402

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


def silver_batch(spark, bars, start="2024-01-01", end="2024-12-31"):
    batch = spark.createDataFrame([("inline-1", "AAPL", start, end, json.dumps(bars))], BATCH_SCHEMA)
    return q.classify(q.parse_bars(batch.selectExpr(
        "'yahoo' AS source", "symbol", "'1d' AS bar_interval", "requested_from",
        "requested_to_exclusive", "payload",
    )))


def show(title, df, cols=None):
    print(f"\n### {title}")
    df = df.select(*cols) if cols else df
    rows = df.collect()
    names = df.columns
    print(" | ".join(names))
    for r in rows:
        print(" | ".join("" if r[c] is None else str(r[c]) for c in names))


def weekdays(start, n):
    days, d = [], start
    while len(days) < n:
        if d.weekday() < 5:
            days.append(d)
        d += timedelta(days=1)
    return days


def main():
    spark = (
        SparkSession.builder.master("local[1]").appName("inline-checks")
        .config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "1").getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")

    # 1. Silver rules: 2024-01-05 Fri, 01-06 Sat, 01-08 Mon, 01-09 Tue, 01-10 Wed.
    bars = [
        bar("2024-01-05", 1000.0),    # valid baseline bar
        bar("2024-01-06", 10.5),      # Saturday + fractional volume -> weekend_session only
        bar("2024-01-08", 1200.25),   # Monday + fractional volume -> fractional_volume
        bar("2024-01-09", 1200.0),    # whole-valued double -> accepted
        bar("2024-01-10", 0.0),       # zero volume -> accepted + zero_volume warning
    ]
    classified = silver_batch(spark, bars)
    show(
        "Silver inline: reasons per bar",
        classified.orderBy("bar_date"),
        ["symbol", "bar_date", "volume", "reject_reason", "warning_reason"],
    )
    accepted = q.accepted_bars(classified)
    show("Silver inline: accepted bars", accepted.orderBy("bar_date"), ["symbol", "bar_date", "volume"])
    print("warning_counts:", q.warning_counts(classified))

    # 2. Accepted zero-volume bar contributes one session and zero volume to the monthly rollup.
    monthly = q.monthly_summary(accepted)
    show(
        "Gold inline: monthly rollup from accepted bars",
        monthly,
        ["symbol", "bar_month", "observed_sessions", "total_volume", "close_change_pct"],
    )

    # 3. Classifier edge cases: precedence and conflict.
    edge = silver_batch(spark, [
        bar("2024-01-13", -5.5),      # Saturday, negative volume -> invalid_ohlcv (baseline first)
        bar("2024-01-16", 100.0),
        bar("2024-01-16", 200.0),     # two valid versions -> conflicting_bar_key
        bar("2024-01-17", 0.0),
        bar("2024-01-17", 0.5),       # zero-volume accepted + fractional rejected, no conflict
    ])
    show(
        "Silver inline: baseline before new rules, conflict among remaining rows",
        edge.orderBy("bar_date", "volume"),
        ["bar_date", "volume", "reject_reason", "warning_reason"],
    )
    print("warning_counts (edge):", q.warning_counts(edge))

    # 4. Gold crossovers on a synthetic series. The live run had no crossover events, so the
    #    same Gold calculation is exercised here on constructed daily bars.
    #    Bars 1-200: 101..300 rising   -> sma_50 > sma_200 from bar 200.
    #    Bars 201-400: 299..100 falling -> death cross.
    #    Bars 401-600: 101..300 rising  -> golden cross.
    #    A crossover with equality on the current session is covered by check 5.
    #    Bars 1-200: 101..300 rising   -> sma_50 > sma_200 from bar 200.
    #    Bars 201-400: 299..100 falling -> death cross.
    #    Bars 401-600: 101..300 rising  -> golden cross.
    closes = [float(c) for c in range(101, 301)] + [float(c) for c in range(299, 99, -1)] + [
        float(c) for c in range(101, 301)
    ]
    days = weekdays(date(2020, 1, 6), len(closes))
    silver = spark.createDataFrame(
        [("yahoo", "SYNTH", "1d", day, c, c + 1.0, c - 1.0, c, 100.0) for day, c in zip(days, closes)],
        SILVER_SCHEMA,
    )
    views = q.session_views(silver)
    show(
        "Gold inline: warm-up sessions before the first possible signal (no events)",
        views.where("session_number IN (1, 50, 199, 200)").orderBy("session_number"),
        ["session_number", "bar_date", "close", "sma_50", "sma_200", "prev_sma_50", "prev_sma_200", "signal_type"],
    )
    events = q.crossover_events(silver).orderBy("bar_date")
    show("Gold inline: crossover events", events, ["symbol", "bar_date", "sma_50", "sma_200", "signal_type"])
    event_dates = [r["bar_date"] for r in events.collect()]
    prevs = set()
    for d in event_dates:
        prevs.add((silver.where(f"bar_date < DATE '{d}'").agg({"bar_date": "max"}).first()[0]))
    show(
        "Gold inline: previous session for each event",
        views.where(q.F.col("bar_date").isin(event_dates + sorted(prevs))).orderBy("bar_date"),
        ["session_number", "bar_date", "close", "sma_50", "sma_200", "prev_sma_50", "prev_sma_200", "signal_type"],
    )
    next_dates = [days[days.index(d) + 1] for d in event_dates]
    show(
        "Gold inline: session after each event stays strictly on the same side (no repeat)",
        views.where(q.F.col("bar_date").isin(next_dates)).orderBy("bar_date"),
        ["session_number", "bar_date", "close", "sma_50", "sma_200", "prev_sma_50", "prev_sma_200", "signal_type"],
    )

    # 5. Equality on the current session does not signal; the next strictly-above session does.
    eq_closes = [100.0] * 200 + [100.0, 300.0]
    eq_days = weekdays(date(2020, 1, 6), len(eq_closes))
    eq_silver = spark.createDataFrame(
        [("yahoo", "EQ", "1d", day, c, c + 1.0, c - 1.0, c, 100.0) for day, c in zip(eq_days, eq_closes)],
        SILVER_SCHEMA,
    )
    show(
        "Gold inline: equality on bar 201 does not signal, bar 202 golden-crosses",
        q.session_views(eq_silver).where("session_number >= 200").orderBy("session_number"),
        ["session_number", "bar_date", "close", "sma_50", "sma_200", "prev_sma_50", "prev_sma_200", "signal_type"],
    )
    spark.stop()


if __name__ == "__main__":
    main()
