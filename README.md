# Yahoo Finance stock bars: Bronze → Silver → Gold (Databricks)

A Databricks pipeline that downloads daily Yahoo Finance bars, validates them, quarantines
rejects, and publishes a monthly rollup plus daily golden/death crossover signals.

## Layout

| Path | What it is |
| --- | --- |
| `00_driver.py` | One runnable entry point: runs Bronze, passes its `batch_id` to Silver, then runs Gold. |
| `01_bronze.py` | Fetches Yahoo daily bars into `<prefix>_bronze` and sets the `batch_id` task value. |
| `02_silver.py` | Validates the batch, writes rejects to `<prefix>_quarantine`, merges accepted bars into `<prefix>_silver`, reports `zero_volume` warnings. |
| `03_gold.py` | Rebuilds `<prefix>_gold_monthly` and `<prefix>_gold_crossovers` from Silver only. |
| `04_inline_checks.py` | Synthetic-row Spark checks of the Silver rules and Gold crossover math (not the live tables). |
| `fetch_yahoo.py` | Yahoo Finance snapshot downloader (kept next to Bronze). |
| `lib/bar_quality.py` | Shared PySpark validation and crossover logic used by Silver, Gold and the checks. |
| `databricks.yml` | Databricks bundle with the `stock_pipeline` job (`bronze → silver → gold`, `depends_on`) and include of dashboard/Genie resources. |
| `job_stock_pipeline.yml` | The same job definition as a standalone YAML file. |
| `resources/stock_bars_dashboard.yml` | AI/BI dashboard (Overview, Crossovers, Data quality, Filters) over the prefixed Silver and Gold tables. |
| `resources/stock_bars_genie.yml` | Genie Agent definition (tables, descriptions, joins, instructions, sample questions and example SQL). |
| `config.py`, `.env.example` | Local settings helper and template; real values live in the gitignored `.env`. |
| `scripts/apply_metadata.py` | Adds the Unity Catalog table and column comments used by the dashboard and Genie Agent. |
| `scripts/run_checks.py` | Runs the inline checks on local Spark and prints every table. |
| `scripts/sql.py`, `scripts/gather_evidence.py`, `scripts/snapshot.py` | Helpers that query the published tables and compare replay snapshots. |
| `tests/test_bar_quality.py` | pytest (local Spark) checks for the shared module. |
| `evidence.md` | Run settings, published-table checks, replay comparison, inline check output. |
| `lake-flow.md` (+ rendered PNG) | Lake flow diagram with traced examples. |

## Setup and launch

Prerequisites: a Databricks workspace with a writable Unity Catalog schema (the running user needs
`USE CATALOG`, `USE SCHEMA`, `CREATE TABLE` there), and the Databricks CLI authenticated
(`databricks auth login` or `~/.databrickscfg`).

1. Copy `.env.example` to `.env` (gitignored) and set your own values:

   ```bash
   cp .env.example .env
   # LAB_CATALOG=<catalog>
   # LAB_SCHEMA=<your writable schema>
   # LAB_PREFIX=stock_lab_dq
   # DATABRICKS_WAREHOUSE_ID=<your SQL warehouse id>
   # BUNDLE_VAR_<catalog|schema|prefix|warehouse_id>=$LAB_* / $DATABRICKS_WAREHOUSE_ID
   ```

2. Deploy and run from the repository root:

   ```bash
   set -a; . ./.env; set +a
   databricks bundle validate -t dev
   databricks bundle deploy -t dev
   databricks bundle run stock_pipeline -t dev -- \
     --catalog "$LAB_CATALOG" --schema "$LAB_SCHEMA" --prefix "$LAB_PREFIX" \
     --symbols AAPL,MSFT,NVDA --start 2024-12-01 --end 2026-01-01 \
     --inject_bad_bar no --run_storage_lab no
   ```

   The bundle uploads the root notebooks to the workspace and the job points at them; `lib/bar_quality.py`
   and `fetch_yahoo.py` sit next to the notebooks in the uploaded folder. The job tasks share one
   serverless environment (`stock_env`, `yfinance==1.9.0`).

   The same `bundle deploy` also creates the AI/BI dashboard and Genie Agent from
   `resources/stock_bars_dashboard.yml` and `resources/stock_bars_genie.yml`, using the
   `catalog`, `schema`, `prefix` and `warehouse_id` variables from `.env` (`BUNDLE_VAR_*`).
   Run `python scripts/apply_metadata.py` once to apply the Unity Catalog table and column
   comments; the dashboard and Genie Agent both read the prefixed Silver, quarantine and Gold
   tables (never Bronze). The dashboard is published to the bundle resource folder and the
   Genie Agent appears in the Genie Agents list; grant viewers access to the warehouse and
   tables and share the dashboard/agent from the workspace UI. The dev-mode resource names
   include a `[dev <schema>]` prefix.

* `--start` / `--end`: UTC-excluded end date. The run needs at least 201 accepted trading sessions
  per ticker to produce a crossover; the default 90-day range is too short, so pick ~13+ months
  (the example yields 271 sessions per ticker).
* `--replay_batch_id <batch_id>`: Bronze verifies the saved snapshot and hands its batch ID to
  Silver without calling Yahoo; Silver re-merges that batch and Gold rebuilds.

### Run it from a notebook instead

Open the deployed `00_driver` (or this repo's `00_driver.py` in a Git folder), set the widgets
(`catalog`, `schema`, `prefix`, `symbols`, `start`, `end`, and optionally a saved `batch_id` to
replay), and run all cells. The driver calls `./01_bronze`, reads the `batch_id` task value
(falling back to Bronze's JSON result), calls `./02_silver` with it, then `./03_gold`. A failed
stage raises and later stages do not run. Add `yfinance==1.9.0` to the notebook environment for the
download.

### Tables

| Table | Contents |
| --- | --- |
| `<prefix>_bronze` | Raw Yahoo snapshots, one row per ticker per download, with `batch_id`. |
| `<prefix>_silver` | Accepted bars, one row per `(source, symbol, bar_interval, bar_date)`, with a Delta `valid_ohlcv` CHECK. |
| `<prefix>_quarantine` | Rejected bars with `reject_reason` and `batch_id`; replaced for the replayed batch. |
| `<prefix>_gold_monthly` | Monthly rollup from Silver (observed sessions, volume, price range, close change). |
| `<prefix>_gold_crossovers` | Golden/death cross events with `sma_50`, `sma_200`, `signal_type`. Published even when empty. |

## Silver rules (in order)

1. Exact-duplicate collapse.
2. Baseline: `missing_or_unparseable_record`, `invalid_session_date`, `invalid_ohlcv`.
3. `weekend_session`: a Yahoo `1d` bar dated Saturday or Sunday.
4. `fractional_volume`: nonnegative finite Yahoo `1d` volume with a fractional part (zero and whole
   doubles pass).
5. `conflicting_bar_key`: more than one remaining valid version for the same bar key.

One reason per rejected row. An accepted Yahoo `1d` bar with `volume = 0` stays in Silver. The
`zero_volume` warning count is reported for the batch even when it is 0.

## Gold crossovers

Partition by `(source, symbol, bar_interval)`, order by `bar_date`, and take `avg(close)` over the
last 50 and 200 observed sessions including the current bar. Compare the current session with the
previous observed session: `golden_cross` when the previous `sma_50 <= sma_200` and the current
`sma_50 > sma_200`; `death_cross` when the previous `sma_50 >= sma_200` and the current
`sma_50 < sma_200`. Both averages must exist on both sessions, so the first possible signal is the
201st session. Equality on the current session does not signal, and no partial windows are used.
Gold rebuilds both tables from Silver on every run, so reruns with unchanged Silver give identical
rows.

## Notes

* The catalog/schema/prefix used for the evidence run are in the local `.env`, not in the committed
  code. The evidence in `evidence.md` was collected from the student's writable Unity Catalog
  schema (`main.default` is not writable by this user).
* `databricks.yml` has no workspace host or user name; those come from your CLI profile.

## Local checks

```bash
uv venv -p 3.12 .venv-test
uv pip install -p .venv-test/bin/python "pyspark==3.5.3" pytest
.venv-test/bin/python -m pytest tests -q          # 11 tests
.venv-test/bin/python scripts/run_checks.py       # inline checks with printed tables
```
