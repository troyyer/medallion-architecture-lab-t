# Evidence — Yahoo Finance bar pipeline (Bronze → Silver → Gold)

All values below come from the published Delta tables after the job runs on
2026-12-27 (UTC) in the student schema under `bootcamp_students` (from the local `.env`). The raw output of the evidence
queries is in [`evidence/published_tables.md`](evidence/published_tables.md) (run against the schema in the
local `.env`, quoted below); the replay digests
are in [`evidence/replay_before.json`](evidence/replay_before.json) and
[`evidence/replay_after.json`](evidence/replay_after.json); the inline check output is in
[`evidence/inline_checks.txt`](evidence/inline_checks.txt) and can be
regenerated with `python scripts/run_checks.py`.

## Run settings

| Parameter | Value |
| --- | --- |
| catalog | `bootcamp_students` |
| schema | `<schema>` (from local `.env`; not committed) |
| prefix | `stock_lab_dq` |
| symbols | `AAPL,MSFT,NVDA` |
| start | `2024-12-01` |
| end (exclusive) | `2026-01-01` |
| inject_bad_bar | `no` |
| run_storage_lab | `no` |
| Bronze `batch_id` | `3ba4ee0d9596830ea31aaf276b9ea3e3a510fdb160c82341104e24d73829d22b` |
| Job | `[dev] Yahoo Finance stock bars` (id `972644808480227`) |
| Live run | `https://dbc-7b106152-caf3.cloud.databricks.com/jobs/972644808480227/runs/232689396446054` — SUCCESS (bronze `235712665723024`, silver `795131638739540`, gold `537368252999251`) |
| Replay run | `https://dbc-7b106152-caf3.cloud.databricks.com/jobs/972644808480227/runs/735024966803670` — SUCCESS with `--replay_batch_id 3ba4ee0d…d22b` (bronze `354985223539161`, silver `722489052237745`, gold `296625221112879`); Bronze returned `replay 3ba4ee0d…d22b` and skipped the Yahoo download. |

Why this schema: the account can read `main.default` but `CREATE TABLE` there fails with
`PERMISSION_DENIED` (observed on the first Bronze attempt, run `717365212245195`; in that run
Silver and Gold were `SKIPPED / UPSTREAM_FAILED`, which also confirms the dependency chain). The
student schema in `bootcamp_students` is owned by the running user and carries the tables; the
catalog/schema are supplied from the local `.env`, not from the committed code.

Earlier development job (history only): the preliminary runs were made by job `794370864960240`
(the earlier `medallion_arch_trial` bundle, since removed), including live run `954876800550141`
and replay attempt `708596117362497`. That replay attempt did not skip the Yahoo download because
`replay_batch_id` was not yet wired into Bronze. Job `794370864960240` has no schedule and is kept
only as run history; every run cited below is from job `972644808480227`.

Launch command (from the repository root, with `.env` holding the catalog/schema/prefix):

```bash
set -a; . ./.env; set +a
databricks bundle validate -t dev
databricks bundle deploy -t dev
databricks bundle run stock_pipeline -t dev -- \
  --catalog "$LAB_CATALOG" --schema "$LAB_SCHEMA" --prefix "$LAB_PREFIX" \
  --symbols AAPL,MSFT,NVDA --start 2024-12-01 --end 2026-01-01 \
  --inject_bad_bar no --run_storage_lab no
# replay without Yahoo:
databricks bundle run stock_pipeline -t dev -- \
  --catalog "$LAB_CATALOG" --schema "$LAB_SCHEMA" --prefix "$LAB_PREFIX" \
  --symbols AAPL,MSFT,NVDA --start 2024-12-01 --end 2026-01-01 \
  --inject_bad_bar no --run_storage_lab no \
  --replay_batch_id 3ba4ee0d9596830ea31aaf276b9ea3e3a510fdb160c82341104e24d73829d22b
```

Job task states of the live run (`jobs get-run 232689396446054`):
`bronze` SUCCESS → `silver` SUCCESS → `gold` SUCCESS. Task dependencies are `silver.depends_on =
[ bronze ]` and `gold.depends_on = [ silver ]`, and Silver receives `batch_id` from
`{{tasks.bronze.values.batch_id}}`.

## Bronze

`SELECT source, symbol, requested_from, requested_to_exclusive, fetched_at, length(payload)
FROM bootcamp_students.<schema>.stock_lab_dq_bronze WHERE batch_id = '3ba4ee…d22b'`:

| source | symbol | requested_from | requested_to_exclusive | fetched_at | payload_chars |
| --- | --- | --- | --- | --- | --- |
| yahoo | AAPL | 2024-12-01 | 2026-01-01 | 2026-12-27T04:24:47.632158+00:00 | 41385 |
| yahoo | MSFT | 2024-12-01 | 2026-01-01 | 2026-12-27T04:24:47.632158+00:00 | 40829 |
| yahoo | NVDA | 2024-12-01 | 2026-01-01 | 2026-12-27T04:24:47.632158+00:00 | 41760 |

One snapshot per ticker for the single `batch_id`; Silver `processed Bronze batch 3ba4ee…d22b`
(the same ID passed by the job).

## Silver — accepted bars

Per ticker in the published `stock_lab_dq_silver` table:

| source | symbol | accepted_bars | first_date | last_date |
| --- | --- | --- | --- | --- |
| yahoo | AAPL | 271 | 2024-12-02 | 2025-12-31 |
| yahoo | MSFT | 271 | 2024-12-02 | 2025-12-31 |
| yahoo | NVDA | 271 | 2024-12-02 | 2025-12-31 |

Sample rows (latest three per ticker):

| symbol | bar_date | open | high | low | close | volume |
| --- | --- | --- | --- | --- | --- | --- |
| AAPL | 2025-12-31 | 273.06 | 273.68 | 271.75 | 271.86 | 2.72936E7 |
| AAPL | 2025-12-30 | 272.81 | 274.08 | 272.28 | 273.08 | 2.21396E7 |
| AAPL | 2025-12-29 | 272.69 | 274.36 | 272.35 | 273.76 | 2.37152E7 |
| MSFT | 2025-12-31 | 487.84 | 488.14 | 483.30 | 483.62 | 1.56016E7 |
| MSFT | 2025-12-30 | 485.93 | 489.68 | 485.50 | 487.48 | 1.39445E7 |
| MSFT | 2025-12-29 | 484.86 | 488.35 | 484.18 | 487.10 | 1.08934E7 |
| NVDA | 2025-12-31 | 189.57 | 190.56 | 186.49 | 186.50 | 1.201005E8 |
| NVDA | 2025-12-30 | 188.24 | 188.99 | 186.93 | 187.54 | 9.76873E7 |
| NVDA | 2025-12-29 | 187.71 | 188.76 | 185.91 | 188.22 | 1.200061E8 |

271 accepted bars per ticker ≥ 201, so each ticker has enough sessions for a crossover. No
duplicate bar keys (`GROUP BY source, symbol, bar_interval, bar_date HAVING count(*) > 1` returned
no rows).

### Quarantine and warnings for the batch

`GROUP BY reject_reason` on `stock_lab_dq_quarantine WHERE batch_id = '3ba4ee…d22b'` returned
**no rows** — the live Yahoo data had no rejects (no weekend bars, no fractional volumes, no
conflicts). `zero_volume` count for the batch: **0** (no Silver rows have `volume = 0`; the
notebook printed `Batch 3ba4ee…d22b warning counts: {'zero_volume': 0}`).

## Gold monthly vs Silver — AAPL, 2025-03

| gold_sessions | silver_sessions | gold_volume | silver_volume |
| --- | --- | --- | --- |
| 21 | 21 | 1.1152395E9 | 1.1152395E9 |

`stock_lab_dq_gold_monthly` and a direct count/sum of the matching `stock_lab_dq_silver` rows agree.

## Gold crossovers

`stock_lab_dq_gold_crossovers` has **0 rows** after the live run: none of the three tickers had a
golden or death cross in the 271-session window (the table was still published with its schema).
The signal logic is demonstrated below with synthetic Spark data instead.

## Inline Spark checks (synthetic rows, separate from the live tables)

Run locally with `.venv-test/bin/python scripts/run_checks.py` (same `lib/bar_quality.py` code as
the notebooks); the same checks are in `04_inline_checks.py`. Full output:
`evidence/inline_checks.txt`.

### Silver rules

| bar | date | note | reject_reason | warning_reason |
| --- | --- | --- | --- | --- |
| AAPL | 2024-01-05 (Fri) | valid baseline bar | — | — |
| AAPL | 2024-01-06 (Sat) | weekend **and** fractional volume 10.5 | `weekend_session` | — |
| AAPL | 2024-01-08 (Mon) | fractional volume 1200.25 | `fractional_volume` | — |
| AAPL | 2024-01-09 (Tue) | whole-valued 1200.0 | — | — |
| AAPL | 2024-01-10 (Wed) | zero volume | — | `zero_volume` |

`warning_counts: {'zero_volume': 1}`. Accepted bars: 01-05 (1000), 01-09 (1200), 01-10 (0).
The weekend + fractional bar receives only `weekend_session`.

Precedence and conflicts: `AAPL 2024-01-13` (Saturday) with volume −5.5 → `invalid_ohlcv`
(baseline first, not `weekend_session`); two valid versions of `2024-01-16` → both
`conflicting_bar_key`; `2024-01-17` with a zero-volume version and a fractional 0.5 version → the
zero-volume row is accepted with the warning and only the 0.5 row is `fractional_volume`.

### Zero-volume bar in the monthly rollup

`monthly_summary(accepted)` → `AAPL 2024-01-01: observed_sessions = 3, total_volume = 2200.0`
(the zero-volume bar adds one session and zero volume).

### Gold crossovers on synthetic series

Bars 1–200 rising 101→300, bars 201–400 falling 299→100, bars 401–600 rising 101→300:

| event | date | session | previous session | sma_50 prev → curr | sma_200 prev → curr | signal |
| --- | --- | --- | --- | --- | --- | --- |
| death cross | 2021-01-27 | 278 | 2021-01-26 (277) | 247.5 → 246.5 | 247.47 → 247.69 | `death_cross` (prev 247.5 ≥ 247.47; curr 246.5 < 247.69) |
| golden cross | 2021-11-03 | 478 | 2021-11-02 (477) | 152.5 → 153.5 | 152.53 → 152.31 | `golden_cross` (prev 152.5 ≤ 152.53; curr 153.5 > 152.31) |

* Warm-up: sessions 1, 50, 199, 200 have no `signal_type`; the first full `sma_200` is session 200
  and no event can occur before session 201.
* Same side does not repeat: sessions 279 (245.5 < 247.9) and 479 (154.5 > 152.1) stay strictly on
  the same side as the event session and emit no event.
* Equality: series 100×200 bars + 100 + 300 → session 201 has `sma_50 = sma_200 = 100` (no
  event); session 202 has `sma_50 = 104 > sma_200 = 101` → `golden_cross`.

## Replay comparison

Before (live run `232689396446054`) and after replaying the saved batch `3ba4ee0d…d22b` through
the job as run `735024966803670` with `--replay_batch_id` (Bronze verified the saved snapshot and
skipped Yahoo, Silver re-merged the same batch, Gold rebuilt):

| check | before | after | same |
| --- | --- | --- | --- |
| silver_count | 813 | 813 | yes |
| silver_digest | c51333c9da885df3d1584f2e01105aff1c35ccf066bf13e7e6b9ea870ebaee86 | c51333c9da885df3d1584f2e01105aff1c35ccf066bf13e7e6b9ea870ebaee86 | yes |
| quarantine_batch_count | 0 | 0 | yes |
| quarantine_batch_digest | e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855 | e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855 | yes |
| gold_monthly_count | 39 | 39 | yes |
| gold_monthly_digest | 89f9525afa3d5713dc71c10f3e67063c1b9bd83ee67e6e2e367fc04f851c7385 | 89f9525afa3d5713dc71c10f3e67063c1b9bd83ee67e6e2e367fc04f851c7385 | yes |
| gold_crossovers_count | 0 | 0 | yes |
| gold_crossovers_digest | e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855 | e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855 | yes |

Digests are `sha2(concat_ws('|', collect_list(<ordered row>)), 256)` over every column, so equal
digests mean identical rows and order. The duplicate-key check after replay returned no rows.

## Files to rerun the checks

* `scripts/run_checks.py` — inline Spark checks on synthetic rows (prints every table).
* `04_inline_checks.py` — the same checks as a Databricks notebook.
* `scripts/sql.py`, `scripts/gather_evidence.py`, `scripts/snapshot.py` — published-table queries,
  evidence collection, and replay digest comparison.
* `tests/test_bar_quality.py` — 11 local pytest checks for the shared module (`pytest -q`).
* `lib/bar_quality.py` — the validation and crossover code under test.

## Notes

* The local environment had no way to fetch screenshots of the Databricks UI; the job/task states
  and run URLs above come from the Jobs API (`databricks jobs get-run`), and the table numbers
  from the SQL warehouse against the workspace.
* Live Yahoo data covered none of the new Silver rules and no crossovers, so the inline checks
  above are the evidence for those cases; they are kept separate from the live tables.
* Two earlier attempts failed while developing the notebook loading (notebook `__file__` is not
  defined on Databricks) and a cancelled retry raced on `ADD CONSTRAINT`; the runs listed here are
  the clean end-to-end run and its replay.

## Submission layout

The required files are at the repository root (there is no separate bundle copy):

| Requirement | Files |
| --- | --- |
| Full Databricks source notebooks and local dependencies | `01_bronze.py`, `02_silver.py`, `03_gold.py`, `fetch_yahoo.py`, `04_inline_checks.py`, `stock_lab_databricks.py`, `lib/bar_quality.py` |
| Runnable Databricks job definition and driver notebook, setup and launch | `databricks.yml`, `job_stock_pipeline.yml`, `00_driver.py`, `README.md` |
| Evidence | `evidence.md`, `evidence/` (`published_tables.md`, `replay_before.json`, `replay_after.json`, `inline_checks.txt`), `scripts/`, `tests/` |
| Lake flow diagram | `lake-flow.md` (Mermaid) and `lake-flow.png` |

Silver and Gold load `lib/bar_quality.py`, which is deployed next to the notebooks by the bundle.
The catalog, prefix and schema used for the runs live in the local gitignored `.env` (template
in `.env.example`) and are not committed; the catalog and prefix are quoted here as part of the
evidence.
