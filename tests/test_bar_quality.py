"""Local Spark checks for the shared Silver validation and Gold crossover math."""

import json
from datetime import date, timedelta

from pyspark.sql import types as T

from bar_quality import (
    accepted_bars,
    classify,
    crossover_events,
    monthly_summary,
    parse_bars,
    rejected_bars,
    warning_counts,
)

BAR_SCHEMA = T.StructType([
    T.StructField("batch_id", T.StringType(), False),
    T.StructField("symbol", T.StringType(), False),
    T.StructField("requested_from", T.StringType(), False),
    T.StructField("requested_to_exclusive", T.StringType(), False),
    T.StructField("payload", T.StringType(), False),
])


def bar(day, volume=1000.0, close=10.0, **over):
    row = {"date": day, "open": close, "high": close + 1.0, "low": close - 1.0, "close": close, "volume": volume}
    row.update(over)
    return row


def batch_of(spark, bars, start="2024-01-01", end="2024-12-31", raw_payload=None):
    payload = raw_payload if raw_payload is not None else json.dumps(bars)
    return spark.createDataFrame([("b1", "AAPL", start, end, payload)], BAR_SCHEMA)


def classify_rows(spark, bars, **kw):
    batch = batch_of(spark, bars, **kw).selectExpr(
        "'yahoo' AS source", "symbol", "'1d' AS bar_interval", "requested_from",
        "requested_to_exclusive", "payload",
    )
    return classify(parse_bars(batch))


def reasons_by_date(classified):
    return {row["bar_date"].isoformat(): row["reject_reason"] for row in classified.collect()}


def test_weekend_with_fractional_volume_gets_only_weekend_reason(spark):
    # 2024-01-06 is a Saturday, 2024-01-07 a Sunday, 2024-01-08 a Monday.
    rows = classify_rows(spark, [
        bar("2024-01-06", volume=10.5),
        bar("2024-01-07", volume=10.5),
    ])
    assert reasons_by_date(rows) == {
        "2024-01-06": "weekend_session",
        "2024-01-07": "weekend_session",
    }
    assert warning_counts(rows) == {"zero_volume": 0}


def test_weekday_fractional_rejected_whole_and_zero_pass(spark):
    rows = classify_rows(spark, [
        bar("2024-01-08", volume=1200.25),
        bar("2024-01-09", volume=1200.0),
        bar("2024-01-10", volume=0.0),
    ])
    assert reasons_by_date(rows) == {
        "2024-01-08": "fractional_volume",
        "2024-01-09": None,
        "2024-01-10": None,
    }
    assert warning_counts(rows) == {"zero_volume": 1}
    accepted = accepted_bars(rows).orderBy("bar_date").collect()
    assert [r["bar_date"].isoformat() for r in accepted] == ["2024-01-09", "2024-01-10"]
    assert [r["volume"] for r in accepted] == [1200.0, 0.0]
    rejected = rejected_bars(rows, "b1").orderBy("bar_date").collect()
    assert [(r["bar_date"].isoformat(), r["reject_reason"], r["batch_id"]) for r in rejected] == [
        ("2024-01-08", "fractional_volume", "b1")
    ]


def test_warning_count_reported_even_when_zero(spark):
    rows = classify_rows(spark, [bar("2024-01-08", volume=100.0)])
    assert warning_counts(rows) == {"zero_volume": 0}


def test_baseline_checks_run_before_new_rules(spark):
    rows = classify_rows(spark, [
        bar("2024-01-13", volume=-5.5),           # Saturday, negative volume -> baseline wins
        bar("2024-01-14", volume=float("nan")),   # Sunday, NaN volume -> baseline wins
        bar("2024-01-15", volume=float("inf")),
        bar("2024-01-16", close=-1.0, volume=0.5),
        bar("2024-01-17", high=5.0, low=20.0, volume=0.5),  # high < low
    ])
    assert reasons_by_date(rows) == {
        "2024-01-13": "invalid_ohlcv",
        "2024-01-14": "invalid_ohlcv",
        "2024-01-15": "invalid_ohlcv",
        "2024-01-16": "invalid_ohlcv",
        "2024-01-17": "invalid_ohlcv",
    }
    assert warning_counts(rows) == {"zero_volume": 0}


def test_missing_and_invalid_date_before_new_rules(spark):
    rows = classify_rows(spark, [
        bar("05/01/2024"),               # unparseable -> invalid_session_date
        bar("2024-02-03"),               # Saturday outside range -> invalid_session_date
        bar("2024-01-13", volume=0.5),   # Saturday in range, fractional -> weekend_session
    ], start="2024-01-01", end="2024-02-01")
    collected = {row["raw_date"]: row["reject_reason"] for row in rows.collect()}
    assert collected == {
        "05/01/2024": "invalid_session_date",
        "2024-02-03": "invalid_session_date",
        "2024-01-13": "weekend_session",
    }
    payload_null = classify(parse_bars(batch_of(spark, [], raw_payload="null").selectExpr(
        "'yahoo' AS source", "symbol", "'1d' AS bar_interval", "requested_from",
        "requested_to_exclusive", "payload",
    )))
    assert [r["reject_reason"] for r in payload_null.collect()] == ["missing_or_unparseable_record"]


def test_exact_duplicates_collapse_and_conflicts_reject(spark):
    rows = classify_rows(spark, [
        bar("2024-01-08", volume=1000.0),
        bar("2024-01-08", volume=1000.0),   # exact duplicate -> collapsed, still accepted
        bar("2024-01-09", volume=1000.0),
        bar("2024-01-09", volume=2000.0),   # two valid versions -> conflict
        bar("2024-01-10", volume=0.0),
        bar("2024-01-10", volume=0.25),     # one valid + one fractional -> only fractional rejected
        bar("2024-01-13", volume=1.5),
        bar("2024-01-13", volume=2.5),      # weekend rejected before conflict detection
        bar("2024-01-11", volume=0.0),
        bar("2024-01-11", volume=5.0),      # conflict even with one zero-volume version
    ])
    reasons = {(r["bar_date"].isoformat(), r["volume"]): r["reject_reason"] for r in rows.collect()}
    assert reasons[("2024-01-08", 1000.0)] is None
    assert rows.where("bar_date = DATE '2024-01-08'").count() == 1
    assert reasons[("2024-01-09", 1000.0)] == "conflicting_bar_key"
    assert reasons[("2024-01-09", 2000.0)] == "conflicting_bar_key"
    assert reasons[("2024-01-10", 0.0)] is None
    assert reasons[("2024-01-10", 0.25)] == "fractional_volume"
    assert reasons[("2024-01-13", 1.5)] == "weekend_session"
    assert reasons[("2024-01-13", 2.5)] == "weekend_session"
    assert rows.where("bar_date = DATE '2024-01-13'").count() == 2
    assert reasons[("2024-01-11", 0.0)] == "conflicting_bar_key"
    assert reasons[("2024-01-11", 5.0)] == "conflicting_bar_key"
    # Only the accepted zero-volume bar (2024-01-10) counts; the 2024-01-11 zero-volume bar
    # was rejected as a conflict and must not be warned.
    assert warning_counts(rows) == {"zero_volume": 1}
    conflict_zero = classify_rows(spark, [
        bar("2024-01-11", volume=0.0),
        bar("2024-01-11", volume=5.0),
    ])
    assert warning_counts(conflict_zero) == {"zero_volume": 0}


def weekdays(start: date, n: int):
    days, current = [], start
    while len(days) < n:
        if current.weekday() < 5:
            days.append(current)
        current += timedelta(days=1)
    return days


def silver_frame(spark, rows):
    schema = T.StructType([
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
    return spark.createDataFrame(rows, schema)


def crossover_series(closes, symbol="TEST", volume=100.0, start=date(2020, 1, 6)):
    return [
        ("yahoo", symbol, "1d", day, close, close + 1.0, close - 1.0, close, volume)
        for day, close in zip(weekdays(start, len(closes)), closes)
    ]


def build_series():
    """A series with exactly two crossovers.

    Bars 1-200: closes 101..300 rising, so sma_50 > sma_200 from bar 200 onward.
    Bars 201-400: closes 299..100 falling by 1, so sma_50 drops below sma_200 (death cross).
    Bars 401-600: closes 101..300 rising by 1, so sma_50 rises above sma_200 (golden cross).
    """
    return [float(c) for c in range(101, 301)] + [float(c) for c in range(299, 99, -1)] + [
        float(c) for c in range(101, 301)
    ]


def test_crossover_warmup_and_rules(spark):
    closes = build_series()
    silver = silver_frame(spark, crossover_series(closes))
    events = crossover_events(silver).orderBy("bar_date").collect()
    assert [e["signal_type"] for e in events] == ["death_cross", "golden_cross"]
    days = weekdays(date(2020, 1, 6), len(closes))
    # Both events are on the 278th and 478th sessions; the first possible signal is the 201st.
    assert days.index(events[0]["bar_date"]) == 277  # death cross, 2021-01-27
    assert days.index(events[1]["bar_date"]) == 477  # golden cross, 2021-11-03
    assert all(days.index(e["bar_date"]) >= 200 for e in events)  # no warm-up events
    assert events[0]["sma_50"] < events[0]["sma_200"]
    assert events[1]["sma_50"] > events[1]["sma_200"]


def test_crossover_requires_full_history_on_both_sessions(spark):
    # sma_50 only exceeds sma_200 on bar 200: there is no previous full sma_200, so no event.
    closes = [100.0] * 150 + [200.0] * 50
    assert crossover_events(silver_frame(spark, crossover_series(closes))).count() == 0
    # Bar 201 stays strictly above: same side as bar 200, no event.
    assert crossover_events(silver_frame(spark, crossover_series(closes + [200.0]))).count() == 0


def test_crossover_equality_does_not_signal(spark):
    # sma_50 == sma_200 on bar 201, then sma_50 > sma_200 on bar 202: golden cross on bar 202.
    series = [100.0] * 200 + [100.0, 300.0]
    events = crossover_events(silver_frame(spark, crossover_series(series))).orderBy("bar_date").collect()
    days = weekdays(date(2020, 1, 6), len(series))
    assert [(e["signal_type"], e["bar_date"]) for e in events] == [("golden_cross", days[201])]
    # Crossing from equality to strictly below on the next bar: death cross.
    series = [100.0] * 200 + [100.0, 10.0]
    events = crossover_events(silver_frame(spark, crossover_series(series))).orderBy("bar_date").collect()
    assert [(e["signal_type"], e["bar_date"]) for e in events] == [("death_cross", days[201])]


def test_crossover_ignores_missing_sessions_and_partitions_by_series(spark):
    # Gaps in dates do not matter: only observed sessions count.
    closes = build_series()
    rows = [r for i, r in enumerate(crossover_series(closes)) if i % 7 != 3]
    other = crossover_series([100.0] * len(closes) + [50.0] * 30, "OTHER")
    silver = silver_frame(spark, rows + other)
    events = crossover_events(silver).collect()
    assert sorted((e["symbol"], e["signal_type"]) for e in events) == [
        ("OTHER", "death_cross"), ("TEST", "death_cross"), ("TEST", "golden_cross")
    ]
    # Both averages are averages over observed sessions, not calendar days.
    assert crossover_events(silver_frame(spark, rows)).collect()[0]["sma_200"] is not None


def test_monthly_summary_counts_zero_volume_session(spark):
    silver = silver_frame(spark, [
        ("yahoo", "AAPL", "1d", date(2024, 1, 2), 10.0, 11.0, 9.0, 10.5, 100.0),
        ("yahoo", "AAPL", "1d", date(2024, 1, 3), 10.5, 12.0, 10.0, 11.0, 0.0),
        ("yahoo", "AAPL", "1d", date(2024, 2, 1), 11.0, 12.0, 10.0, 10.0, 50.0),
    ])
    rows = {r["bar_month"].isoformat(): r for r in monthly_summary(silver).collect()}
    jan = rows["2024-01-01"]
    assert jan["observed_sessions"] == 2
    assert jan["total_volume"] == 100.0
    assert jan["first_open"] == 10.0 and jan["last_close"] == 11.0
    assert jan["close_change_pct"] == 100.0 * (11.0 / 10.5 - 1.0)
    assert rows["2024-02-01"]["close_change_pct"] is None
