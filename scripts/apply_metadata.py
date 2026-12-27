"""Apply Unity Catalog table and column comments for the stock bars tables.

Reads catalog, schema, prefix and the warehouse from the local `.env` (see config.py),
then runs COMMENT ON statements through the Databricks SQL warehouse.

Usage:
    python scripts/apply_metadata.py
"""

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))

import config  # noqa: E402
import sql  # noqa: E402

TABLES = {
    "silver": {
        "comment": (
            "Accepted daily Yahoo Finance bars after Silver validation. One row per "
            "source, symbol, bar_interval and bar_date. Includes zero-volume bars "
            "(volume = 0 is a warning, not a reject)."
        ),
        "columns": {
            "source": "Data source; 'yahoo' for this pipeline.",
            "symbol": "Ticker symbol, for example AAPL, MSFT or NVDA.",
            "bar_interval": "Bar interval; '1d' for daily bars.",
            "bar_date": "Trading-session date.",
            "open": "Opening price for the session, in price units.",
            "high": "Highest price during the session, in price units.",
            "low": "Lowest price during the session, in price units.",
            "close": "Closing price for the session, in price units.",
            "volume": (
                "Session volume in shares. Zero is accepted; fractional volume on a "
                "Yahoo daily bar is rejected."
            ),
        },
    },
    "quarantine": {
        "comment": (
            "Rejected bars from Silver validation. One row per rejected bar with one "
            "reject_reason; never feeds Silver or Gold. The raw payload is in Bronze."
        ),
        "columns": {
            "source": "Data source; 'yahoo' for this pipeline.",
            "symbol": "Ticker symbol from the source record.",
            "bar_interval": "Bar interval; '1d' for daily bars.",
            "bar_date": "Parsed session date when available; null when the raw date could not be parsed.",
            "open": "Parsed opening price, or null when unavailable.",
            "high": "Parsed high price, or null when unavailable.",
            "low": "Parsed low price, or null when unavailable.",
            "close": "Parsed closing price, or null when unavailable.",
            "volume": "Parsed volume, or null when unavailable.",
            "raw_date": "Raw date string as received in the source payload.",
            "reject_reason": (
                "Single rejection reason: missing_or_unparseable_record, "
                "invalid_session_date, invalid_ohlcv, weekend_session, "
                "fractional_volume, or conflicting_bar_key."
            ),
            "batch_id": "Bronze batch ID that produced the rejected row.",
        },
    },
    "gold_monthly": {
        "comment": (
            "Monthly rollup built from Silver only. One row per source, symbol, "
            "bar_interval and bar_month; bar_month is the first day of the month. "
            "close_change_pct is already a percentage (4.63 = +4.63%)."
        ),
        "columns": {
            "source": "Data source; 'yahoo' for this pipeline.",
            "symbol": "Ticker symbol, for example AAPL, MSFT or NVDA.",
            "bar_interval": "Bar interval; '1d' for daily bars rolled into a month.",
            "bar_month": "First day of the month (date).",
            "first_session": "First observed trading session in the month.",
            "last_session": "Last observed trading session in the month.",
            "observed_sessions": "Number of accepted trading sessions in the month.",
            "first_open": "Open price on the first observed session in the month.",
            "period_high": "Highest high price across observed sessions in the month.",
            "period_low": "Lowest low price across observed sessions in the month.",
            "first_close": "Close price on the first observed session in the month.",
            "last_close": "Close price on the last observed session in the month.",
            "total_volume": "Sum of volume across observed sessions in the month.",
            "close_change_pct": (
                "Percent change from first_close to last_close for the month; already "
                "multiplied by 100 (4.63 = +4.63%)."
            ),
        },
    },
    "gold_crossovers": {
        "comment": (
            "Golden and death crossover events built from Silver. One row per source, "
            "symbol, bar_interval and event bar_date. signal_type is 'golden_cross' or "
            "'death_cross'; events start at the 201st observed session."
        ),
        "columns": {
            "source": "Data source; 'yahoo' for this pipeline.",
            "symbol": "Ticker symbol, for example AAPL, MSFT or NVDA.",
            "bar_interval": "Bar interval; '1d' for daily bars.",
            "bar_date": "Trading-session date of the crossover event.",
            "sma_50": "50-session simple moving average of close at bar_date, in price units.",
            "sma_200": "200-session simple moving average of close at bar_date, in price units.",
            "signal_type": (
                "Crossover type: 'golden_cross' (SMA50 crosses above SMA200) or "
                "'death_cross' (SMA50 crosses below SMA200)."
            ),
        },
    },
}


def _quote_literal(text: str) -> str:
    return "'" + text.replace("'", "''") + "'"


def _quote_ident(name: str) -> str:
    return "`" + name.replace("`", "``") + "`"


def main() -> None:
    catalog, schema, prefix = config.lab_settings()
    for suffix, meta in TABLES.items():
        table = ".".join(
            _quote_ident(part) for part in (catalog, schema, f"{prefix}_{suffix}")
        )
        sql.run_sql(f"COMMENT ON TABLE {table} IS {_quote_literal(meta['comment'])}")
        for column, comment in meta["columns"].items():
            sql.run_sql(
                f"COMMENT ON COLUMN {table}.{_quote_ident(column)} "
                f"IS {_quote_literal(comment)}"
            )
        print(f"updated metadata for {catalog}.{schema}.{prefix}_{suffix}")


if __name__ == "__main__":
    main()
