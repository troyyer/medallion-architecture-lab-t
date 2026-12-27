"""Take a digest snapshot of the published tables and compare two snapshots."""

import hashlib
import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
import config  # noqa: E402
from sql import run_sql  # noqa: E402

# catalog, schema, prefix: CLI args first, then .env (LAB_CATALOG, LAB_SCHEMA, LAB_PREFIX).
CATALOG, SCHEMA, PREFIX = config.lab_settings(sys.argv[2:5])
BATCH_ID = (
    sys.argv[5] if len(sys.argv) >= 6 else
    config.get("LAB_BATCH_ID", "3ba4ee0d9596830ea31aaf276b9ea3e3a510fdb160c82341104e24d73829d22b")
)


def t(suffix):
    return f"`{CATALOG}`.`{SCHEMA}`.`{PREFIX}_{suffix}`"


QUERIES = {
    "silver_count": f"SELECT count(*) FROM {t('silver')}",
    "silver_digest": f"""
        SELECT sha2(concat_ws('|', collect_list(h)), 256) FROM (
          SELECT concat_ws('|', source, symbol, bar_interval, bar_date, open, high, low, close, volume) AS h
          FROM {t('silver')} ORDER BY source, symbol, bar_interval, bar_date)""",
    "quarantine_batch_count": f"SELECT count(*) FROM {t('quarantine')} WHERE batch_id = '{BATCH_ID}'",
    "quarantine_batch_digest": f"""
        SELECT sha2(concat_ws('|', collect_list(h)), 256) FROM (
          SELECT concat_ws('|', source, symbol, bar_interval, bar_date, open, high, low, close, volume,
                           raw_date, reject_reason, batch_id) AS h
          FROM {t('quarantine')} WHERE batch_id = '{BATCH_ID}'
          ORDER BY source, symbol, bar_interval, bar_date, reject_reason, volume)""",
    "gold_monthly_count": f"SELECT count(*) FROM {t('gold_monthly')}",
    "gold_monthly_digest": f"""
        SELECT sha2(concat_ws('|', collect_list(h)), 256) FROM (
          SELECT concat_ws('|', source, symbol, bar_interval, bar_month, first_session, last_session,
                           observed_sessions, first_open, period_high, period_low, first_close, last_close,
                           total_volume, close_change_pct) AS h
          FROM {t('gold_monthly')} ORDER BY source, symbol, bar_interval, bar_month)""",
    "gold_crossovers_count": f"SELECT count(*) FROM {t('gold_crossovers')}",
    "gold_crossovers_digest": f"""
        SELECT sha2(concat_ws('|', collect_list(h)), 256) FROM (
          SELECT concat_ws('|', source, symbol, bar_interval, bar_date, sma_50, sma_200, signal_type) AS h
          FROM {t('gold_crossovers')} ORDER BY source, symbol, bar_interval, bar_date)""",
}


def snapshot():
    out = {}
    for name, sql in QUERIES.items():
        columns, rows = run_sql(sql)
        out[name] = rows[0][0] if rows else None
    return out


if __name__ == "__main__":
    if sys.argv[1] == "take":
        snap = snapshot()
        path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "evidence", sys.argv[6])
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(path, "w") as fh:
            json.dump(snap, fh, indent=2)
        print(json.dumps(snap, indent=2))
    else:
        here = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "evidence")
        before = json.load(open(os.path.join(here, "replay_before.json")))
        after = json.load(open(os.path.join(here, "replay_after.json")))
        print("| check | before | after | same |")
        print("| --- | --- | --- | --- |")
        for k in before:
            print(f"| {k} | {before[k]} | {after[k]} | {before[k] == after[k]} |")
