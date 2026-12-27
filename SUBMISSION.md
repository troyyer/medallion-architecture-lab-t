# Submission — Spark: Data quality for Yahoo Finance bars

Branch `feature/spark-dq-crossovers`. Everything required is at the repository root; the
Databricks bundle (`databricks.yml`) deploys the root notebooks directly.

## Required files

| Requirement | Where |
| --- | --- |
| Full Databricks source notebooks and local dependencies | [`01_bronze.py`](01_bronze.py), [`02_silver.py`](02_silver.py), [`03_gold.py`](03_gold.py), [`fetch_yahoo.py`](fetch_yahoo.py), [`04_inline_checks.py`](04_inline_checks.py), [`stock_lab_databricks.py`](stock_lab_databricks.py), shared module [`lib/bar_quality.py`](lib/bar_quality.py) |
| Runnable Databricks job definition | [`databricks.yml`](databricks.yml) and [`job_stock_pipeline.yml`](job_stock_pipeline.yml) |
| Driver notebook (one entry point) | [`00_driver.py`](00_driver.py) — runs Bronze → Silver (with Bronze's `batch_id`) → Gold |
| Setup and launch instructions | [`README.md`](README.md) (Setup and launch) |
| Evidence | [`evidence.md`](evidence.md) and [`evidence/`](evidence/) |
| Lake flow diagram | [`lake-flow.md`](lake-flow.md) (renderable Mermaid) and [`lake-flow.png`](lake-flow.png) |

## Setup and launch (short form)

```bash
cp .env.example .env      # fill in your catalog, schema, prefix, warehouse id (.env is gitignored)
set -a; . ./.env; set +a
databricks bundle validate -t dev
databricks bundle deploy -t dev
databricks bundle run stock_pipeline -t dev -- \
  --catalog "$LAB_CATALOG" --schema "$LAB_SCHEMA" --prefix "$LAB_PREFIX" \
  --symbols AAPL,MSFT,NVDA --start 2024-12-01 --end 2026-01-01 \
  --inject_bad_bar no --run_storage_lab no
```

The schema is not committed; the evidence in `evidence.md` was collected from the student schema
in the `bootcamp_students` catalog using a local (gitignored) `.env`.

Replay the saved batch without calling Yahoo by adding
`--replay_batch_id 3ba4ee0d9596830ea31aaf276b9ea3e3a510fdb160c82341104e24d73829d22b`.
From a notebook, open `00_driver.py` (or the deployed `00_driver`), set the widgets, and run all
cells. Full details, including local checks, are in [`README.md`](README.md).

## Evidence at a glance

| What | Result |
| --- | --- |
| Live run | job `972644808480227`, run `232689396446054`, all three tasks SUCCESS |
| Bronze | 3 snapshots for `batch_id 3ba4ee0d…d22b` (AAPL, MSFT, NVDA) |
| Silver | 271 accepted bars per ticker, 0 duplicate keys, 0 quarantined rows, `zero_volume` warnings = 0 |
| Gold monthly | AAPL 2025-03: 21 sessions / 1.1152395E9 volume, matches Silver |
| Gold crossovers | 0 live events (none in the window); table published |
| Replay | run `735024966803670` with `--replay_batch_id`: Bronze skipped Yahoo; identical row counts and full-table digests for Silver, quarantine, monthly Gold and crossovers |
| Inline checks | weekend + fractional volume → `weekend_session` only; weekday fractional → `fractional_volume`; zero-volume accepted (1 session, 0 volume); golden and death crosses, warm-up, same-side and equality rules |
| Diagram | [`lake-flow.md`](lake-flow.md), [`lake-flow.png`](lake-flow.png) |

## Rerun the checks

```bash
uv venv -p 3.12 .venv-test
uv pip install -p .venv-test/bin/python "pyspark==3.5.3" pytest
.venv-test/bin/python -m pytest tests -q          # 11 tests
.venv-test/bin/python scripts/run_checks.py       # inline checks, printed tables
```

The published-table queries are in `scripts/gather_evidence.py` and `scripts/snapshot.py` (they
read catalog/schema/prefix from `.env`); the notebook version of the inline checks is
`04_inline_checks.py`.
