# Yahoo Finance stock bars: Bronze → Silver → Gold (Databricks bundle)

A Databricks pipeline that downloads daily Yahoo Finance bars, validates them, quarantines
rejects, and publishes a monthly rollup plus daily golden/death crossover signals.

## Layout

The notebooks are at the repository root, and identical copies live in `medallion_arch_trial/notebooks/`
for the Databricks bundle.

| Path | What it is |
| --- | --- |
| `00_driver.py` | One runnable entry point: runs Bronze, passes its `batch_id` to Silver, then runs Gold. |
| `01_bronze.py` | Fetches Yahoo daily bars into `<prefix>_bronze` and sets the `batch_id` task value. |
| `02_silver.py` | Validates the batch, writes rejects to `<prefix>_quarantine`, merges accepted bars into `<prefix>_silver`, reports `zero_volume` warnings. |
| `03_gold.py` | Rebuilds `<prefix>_gold_monthly` and `<prefix>_gold_crossovers` from Silver only. |
| `04_inline_checks.py` | Synthetic-row Spark checks of the Silver rules and Gold crossover math (not the live tables). |
| `fetch_yahoo.py` | Yahoo Finance snapshot downloader (kept next to Bronze). |
| `medallion_arch_trial/notebooks/lib/bar_quality.py` | Shared PySpark validation and crossover logic used by Silver, Gold and the checks. |
| `job_stock_pipeline.yml` | Copy of the job definition (`medallion_arch_trial/resources/stock_pipeline.yml`). |
| `resources/stock_pipeline.yml` | Databricks job: `bronze → silver → gold` with `depends_on`. |
| `scripts/run_checks.py` | Runs the inline checks on local Spark and prints every table. |
| `scripts/sql.py`, `scripts/gather_evidence.py`, `scripts/snapshot.py` | Small helpers used to collect and compare evidence from the published tables. |
| `tests/test_bar_quality.py` | pytest (local Spark) checks for the shared module. |
| `evidence.md` | Run settings, published-table checks, replay comparison, inline check output. |
| `lake-flow.md` (+ rendered PNG) | Lake flow diagram with traced examples. |

## Setup and launch

Prerequisites: a Databricks workspace with a writable Unity Catalog schema (the running user needs
`USE CATALOG`, `USE SCHEMA`, `CREATE TABLE` there), and the Databricks CLI authenticated
(`databricks auth login` or `~/.databrickscfg`).

From this `medallion_arch_trial` folder:

```bash
databricks bundle validate -t dev
databricks bundle deploy -t dev
databricks bundle run stock_pipeline -t dev -- \
  --catalog lakewatch --schema joseph_parel_dq_lab --prefix stock_lab_dq \
  --symbols AAPL,MSFT,NVDA --start 2024-12-01 --end 2026-01-01 \
  --inject_bad_bar no --run_storage_lab no
```

The job tasks share one serverless environment (`stock_env`, `yfinance==1.9.0`). The
`notebook_path` values point at `../notebooks/*.py`, the files are uploaded with the bundle, and
`lib/bar_quality.py` and `fetch_yahoo.py` sit next to Bronze/Silver/Gold in the workspace folder.
Silver and Gold find `lib/bar_quality.py` in the workspace folder that contains the notebook; if
you run the notebooks from the repository root instead, they fall back to
`medallion_arch_trial/notebooks/lib/bar_quality.py`.

* `--start` / `--end`: UTC-excluded end date (`end` is exclusive, as in the original lab). The run
  needs at least 201 accepted trading sessions per ticker to produce a crossover; the default
  90-day range is too short, so pick a range of ~13+ months. The example above yields 271 sessions
  per ticker.
* `--inject_bad_bar no --run_storage_lab no`: disables the optional negative-volume probe and the
  storage benchmark (the defaults in the job definition are already `no`).
* To replay without calling Yahoo, pass the saved Bronze ID: `--replay_batch_id <batch_id>`. The
  job reuses the snapshot already in `<prefix>_bronze`.

### Run it from a notebook instead

Open the deployed `notebooks/00_driver` (or the root `00_driver.py` in a Git folder), set the widgets (`catalog`, `schema`, `prefix`, `symbols`, `start`, `end`, and optionally a saved
`batch_id` to replay), and run all cells. The driver calls `./01_bronze`, reads the `batch_id` task
value (falling back to Bronze's JSON result), calls `./02_silver` with it, then `./03_gold`. A
failed stage raises and later stages do not run. Add `yfinance==1.9.0` to the notebook environment
for the download. With the notebooks at the repository root, keep `fetch_yahoo.py` in the same
folder; `bar_quality.py` is loaded from `medallion_arch_trial/notebooks/lib/`.

### Tables

With `catalog`, `schema`, `prefix`:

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

## Other

* `lakewatch.joseph_parel_dq_lab` was used for the evidence in `evidence.md` because
  `main.default` is not writable by this user (`CREATE TABLE` is denied); `lakewatch` grants
  `CREATE_TABLE` and `CREATE_SCHEMA` to account users.
* `databricks.yml` targets the `dev` workspace. The `lakeflow_integrations_yaml` artifact and
  `python_artifact` wheel from the template were removed because this pipeline has no Lakeflow
  integrations and the notebooks are loaded from the workspace folder; `pyproject.toml` and
  `uv.lock` remain for the optional dev tooling.

## Local checks

```bash
uv venv -p 3.12 .venv-test
uv pip install -p .venv-test/bin/python "pyspark==3.5.3" pytest
.venv-test/bin/python -m pytest tests -q          # 11 tests
.venv-test/bin/python scripts/run_checks.py       # inline checks with printed tables
```
