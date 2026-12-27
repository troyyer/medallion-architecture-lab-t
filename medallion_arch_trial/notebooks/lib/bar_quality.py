"""Bar validation and crossover math shared by the pipeline notebooks and the inline checks.

Everything here is plain PySpark. ``spark_checks.py`` runs the same logic on synthetic rows,
and ``tests/`` runs it on a local Spark with pytest.
"""

from pyspark.sql import Window
from pyspark.sql import functions as F

PRICES = ("open", "high", "low", "close", "volume")
KEY = ("source", "symbol", "bar_interval", "bar_date")
COLUMNS = (*KEY, *PRICES)

# Reject reasons, in the order they are applied.
MISSING_RECORD = "missing_or_unparseable_record"
INVALID_SESSION_DATE = "invalid_session_date"
INVALID_OHLCV = "invalid_ohlcv"
WEEKEND_SESSION = "weekend_session"
SATURDAY_SUNDAY = (1, 7)  # Spark dayofweek(): 1 = Sunday, 7 = Saturday.
FRACTIONAL_VOLUME = "fractional_volume"
CONFLICTING_BAR_KEY = "conflicting_bar_key"

# Accepted bars that carry a warning.
ZERO_VOLUME = "zero_volume"

# A double close to the largest finite value is treated as finite.
FINITE = " AND ".join(f"abs({name}) <= 1.7976931348623157E308D" for name in PRICES)
VALID_OHLCV = f"""
  {FINITE}
  AND open > 0 AND high > 0 AND low > 0 AND close > 0 AND volume >= 0
  AND high >= greatest(open, close, low)
  AND low <= least(open, close, high)
"""

SMA_SHORT = 50
SMA_LONG = 200


def parse_bars(batch):
    """Explode the JSON payload of a Bronze batch into one row per bar."""
    bar_schema = "array<struct<date:string,open:double,high:double,low:double,close:double,volume:double>>"
    return (
        batch.withColumn("record", F.explode_outer(F.from_json("payload", bar_schema)))
        .select(
            "source", "symbol", "bar_interval", "requested_from", "requested_to_exclusive",
            F.col("record").isNull().alias("missing_record"),
            F.col("record.date").alias("raw_date"),
            *(F.col(f"record.{name}").alias(name) for name in PRICES),
        )
        .withColumn("bar_date", F.expr("try_cast(raw_date AS DATE)"))
    )


def classify(bars):
    """Return one row per distinct bar with ``reject_reason`` and ``warning_reason``.

    Order of checks: exact-duplicate collapse, baseline row checks, weekend session,
    fractional volume, then conflicts among the remaining bars. A row gets at most one
    reject reason. Warnings are assigned only to rows that survive conflict handling.
    """
    baseline = (
        F.when(F.col("missing_record"), F.lit(MISSING_RECORD))
        .when(
            ~F.coalesce(
                F.expr(
                    """
                    raw_date = CAST(bar_date AS STRING)
                    AND bar_date >= CAST(requested_from AS DATE)
                    AND bar_date < CAST(requested_to_exclusive AS DATE)
                    """
                ),
                F.lit(False),
            ),
            F.lit(INVALID_SESSION_DATE),
        )
        .when(~F.coalesce(F.expr(VALID_OHLCV), F.lit(False)), F.lit(INVALID_OHLCV))
    )
    yahoo_daily = (F.col("source") == "yahoo") & (F.col("bar_interval") == "1d")
    # Spark's dayofweek(): 1 = Sunday, 7 = Saturday.
    weekend = yahoo_daily & F.dayofweek("bar_date").isin(*SATURDAY_SUNDAY)
    fractional = (
        yahoo_daily
        & F.coalesce(F.col("volume") >= 0, F.lit(False))
        & (F.coalesce(F.col("volume") % F.lit(1.0), F.lit(0.0)) != F.lit(0.0))
    )
    classified = bars.dropDuplicates().withColumn(
        "reject_reason",
        F.when(baseline.isNotNull(), baseline)
        .when(weekend, F.lit(WEEKEND_SESSION))
        .when(fractional, F.lit(FRACTIONAL_VOLUME)),
    )
    remaining = Window.partitionBy(*KEY)
    classified = classified.withColumn(
        "remaining_versions",
        F.sum(F.col("reject_reason").isNull().cast("int")).over(remaining),
    ).withColumn(
        "reject_reason",
        F.when(
            F.col("reject_reason").isNull() & (F.col("remaining_versions") > 1),
            F.lit(CONFLICTING_BAR_KEY),
        ).otherwise(F.col("reject_reason")),
    )
    return classified.withColumn(
        "warning_reason",
        F.when(F.col("reject_reason").isNull() & (F.col("volume") == 0), F.lit(ZERO_VOLUME)),
    )


def accepted_bars(classified):
    """Bars that passed every rule, including warned zero-volume bars."""
    return classified.where("reject_reason IS NULL").select(*COLUMNS)


def rejected_bars(classified, batch_id: str):
    return classified.where("reject_reason IS NOT NULL").select(
        *COLUMNS, "raw_date", "reject_reason", F.lit(batch_id).alias("batch_id")
    )


def warning_counts(classified):
    """Count accepted bars by warning reason for the batch, always including zero_volume."""
    counts = {
        row["warning_reason"]: row["count"]
        for row in classified.where(F.col("warning_reason").isNotNull())
        .groupBy("warning_reason")
        .count()
        .collect()
    }
    return {ZERO_VOLUME: counts.get(ZERO_VOLUME, 0)}


def monthly_summary(silver):
    """One row per source, ticker, interval, and month from the accepted daily bars."""
    monthly = silver.groupBy(
        "source", "symbol", "bar_interval", F.trunc("bar_date", "MONTH").alias("bar_month")
    ).agg(
        F.min("bar_date").alias("first_session"),
        F.max("bar_date").alias("last_session"),
        F.count("*").alias("observed_sessions"),
        F.min_by("open", "bar_date").alias("first_open"),
        F.max("high").alias("period_high"),
        F.min("low").alias("period_low"),
        F.min_by("close", "bar_date").alias("first_close"),
        F.max_by("close", "bar_date").alias("last_close"),
        F.sum("volume").alias("total_volume"),
    )
    return monthly.select(
        "*",
        F.when(
            F.col("observed_sessions") > 1,
            F.lit(100.0) * (F.col("last_close") / F.col("first_close") - F.lit(1.0)),
        ).alias("close_change_pct"),
    )


def session_views(silver, sma_short: int = SMA_SHORT, sma_long: int = SMA_LONG):
    """Every accepted session with both moving averages, the previous session's averages,
    and the signal (if any) that the session emits."""
    series = Window.partitionBy("source", "symbol", "bar_interval").orderBy("bar_date")
    short_win = series.rowsBetween(-(sma_short - 1), 0)
    long_win = series.rowsBetween(-(sma_long - 1), 0)
    view = (
        silver.withColumn("sma_50", F.avg("close").over(short_win))
        .withColumn("sma_200", F.avg("close").over(long_win))
        .withColumn("session_number", F.row_number().over(series))
        .withColumn("prev_sma_50", F.lag("sma_50", 1).over(series))
        .withColumn("prev_sma_200", F.lag("sma_200", 1).over(series))
        .withColumn("prev_bar_date", F.lag("bar_date", 1).over(series))
    )
    ready = (
        (F.col("session_number") > sma_long)
        & F.col("prev_sma_50").isNotNull() & F.col("prev_sma_200").isNotNull()
        & F.col("sma_50").isNotNull() & F.col("sma_200").isNotNull()
    )
    return view.withColumn(
        "signal_type",
        F.when(
            ready
            & (F.col("prev_sma_50") <= F.col("prev_sma_200"))
            & (F.col("sma_50") > F.col("sma_200")),
            F.lit("golden_cross"),
        ).when(
            ready
            & (F.col("prev_sma_50") >= F.col("prev_sma_200"))
            & (F.col("sma_50") < F.col("sma_200")),
            F.lit("death_cross"),
        ),
    )


def crossover_events(silver, sma_short: int = SMA_SHORT, sma_long: int = SMA_LONG):
    """Golden and death cross events from accepted daily Silver bars.

    Each session is compared with the previous observed session in the same series.
    Both averages must be present on both sessions, so the first possible signal is the
    201st observed bar. Equality on the current session does not signal, and staying
    strictly on the same side does not repeat an event.
    """
    return (
        session_views(silver, sma_short, sma_long)
        .where(F.col("signal_type").isNotNull())
        .select(
            "source", "symbol", "bar_interval", "bar_date",
            F.round("sma_50", 6).alias("sma_50"),
            F.round("sma_200", 6).alias("sma_200"),
            "signal_type",
        )
    )
