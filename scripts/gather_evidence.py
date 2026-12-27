"""Collect evidence from the published tables into evidence.md-friendly text.

Usage: python scripts/gather_evidence.py [catalog] [schema] [prefix] [batch_id]
Run `scripts/sql.py` (the Databricks SQL warehouse) to execute the SQL it uses.
"""

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
import config  # noqa: E402
from sql import run_sql  # noqa: E402

# catalog, schema, prefix: CLI args first, then .env (LAB_CATALOG, LAB_SCHEMA, LAB_PREFIX).
CATALOG, SCHEMA, PREFIX = config.lab_settings(sys.argv[1:4])
BATCH_ID = (
    sys.argv[4] if len(sys.argv) >= 5 else
    config.get("LAB_BATCH_ID", "3ba4ee0d9596830ea31aaf276b9ea3e3a510fdb160c82341104e24d73829d22b")
)


def t(suffix):
    return f"`{CATALOG}`.`{SCHEMA}`.`{PREFIX}_{suffix}`"


def show(title, sql):
    print(f"\n## {title}\n")
    columns, rows = run_sql(sql)
    print("| " + " | ".join(columns) + " |")
    print("| " + " | ".join("---" for _ in columns) + " |")
    for row in rows:
        print("| " + " | ".join("" if v is None else str(v).replace("|", "\\|") for v in row) + " |")


show("Bronze snapshots for the batch", f"""
  SELECT source, symbol, requested_from, requested_to_exclusive, fetched_at,
         length(payload) AS payload_chars
  FROM {t("bronze")} WHERE batch_id = '{BATCH_ID}' ORDER BY symbol
""")
show("Silver: accepted bars per ticker (published table)", f"""
  SELECT source, symbol, count(*) AS accepted_bars, min(bar_date) AS first_date,
         max(bar_date) AS last_date
  FROM {t("silver")} GROUP BY source, symbol ORDER BY symbol
""")
show("Silver: sample rows per ticker", f"""
  SELECT * FROM (
    SELECT source, symbol, bar_interval, bar_date, open, high, low, close, volume,
           row_number() OVER (PARTITION BY symbol ORDER BY bar_date DESC) AS rn
    FROM {t("silver")}
  ) WHERE rn <= 3 ORDER BY symbol, bar_date DESC
""")
show("Quarantine for the batch: counts by reason", f"""
  SELECT reject_reason, count(*) AS rows FROM {t("quarantine")}
  WHERE batch_id = '{BATCH_ID}' GROUP BY reject_reason ORDER BY reject_reason
""")
show("Zero-volume bars in Silver (warning count for the batch)", f"""
  SELECT symbol, count(*) AS zero_volume_bars FROM {t("silver")}
  WHERE volume = 0 GROUP BY symbol ORDER BY symbol
""")
show("Gold monthly vs Silver for one ticker and month (AAPL, 2025-03)", f"""
  WITH g AS (
    SELECT observed_sessions, total_volume FROM {t("gold_monthly")}
    WHERE symbol = 'AAPL' AND bar_month = DATE '2025-03-01'
  ), s AS (
    SELECT count(*) AS observed_sessions, sum(volume) AS total_volume
    FROM {t("silver")}
    WHERE symbol = 'AAPL' AND trunc(bar_date, 'MONTH') = DATE '2025-03-01'
  )
  SELECT g.observed_sessions AS gold_sessions, s.observed_sessions AS silver_sessions,
         g.total_volume AS gold_volume, s.total_volume AS silver_volume
  FROM g CROSS JOIN s
""")
show("Gold crossovers: events", f"""
  SELECT source, symbol, bar_interval, bar_date, sma_50, sma_200, signal_type
  FROM {t("gold_crossovers")} ORDER BY symbol, bar_date
""")
show("Gold crossovers: counts by signal", f"""
  SELECT signal_type, count(*) AS events FROM {t("gold_crossovers")}
  GROUP BY signal_type ORDER BY signal_type
""")
show("Silver duplicate bar keys (must be empty)", f"""
  SELECT source, symbol, bar_interval, bar_date, count(*) AS n
  FROM {t("silver")} GROUP BY 1, 2, 3, 4 HAVING count(*) > 1
""")
show("Table row counts", f"""
  SELECT 'bronze' AS table_name, count(*) AS rows FROM {t("bronze")}
  UNION ALL SELECT 'silver', count(*) FROM {t("silver")}
  UNION ALL SELECT 'quarantine', count(*) FROM {t("quarantine")}
  UNION ALL SELECT 'gold_monthly', count(*) FROM {t("gold_monthly")}
  UNION ALL SELECT 'gold_crossovers', count(*) FROM {t("gold_crossovers")}
""")
