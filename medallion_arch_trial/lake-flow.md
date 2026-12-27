# Lake flow: Yahoo Finance bars → Bronze → Silver → Gold

The pipeline is one Databricks job (`stock_pipeline`, or the `00_driver` notebook) that runs
`01_bronze` → `02_silver` → `03_gold` in order. Bronze writes a batch ID as a task value and Silver
reads it; if a stage fails, later stages do not start.

```mermaid
flowchart TB
    Y["Yahoo Finance<br/>AAPL · MSFT · NVDA daily bars"]
    B[("&lt;prefix&gt;_bronze<br/>Delta · insert-only snapshots<br/>batch_id per download")]
    Y -->|"fetch_yahoo.fetch_pages<br/>one snapshot per ticker"| B

    subgraph SILVER["02_silver · one batch_id per run"]
        direction TB
        P["Parse payload · collapse exact duplicates"]
        C1["Check 1 · baseline<br/>missing_record · invalid_session_date · invalid_ohlcv"]
        C2["Check 2 · weekend session<br/>Yahoo 1d bar on Sat or Sun"]
        C3["Check 3 · fractional volume<br/>volume has a fractional part"]
        C4["Check 4 · conflicts<br/>more than one valid version of a bar key"]
        A["Accepted bars<br/>(includes volume = 0)"]
        W["Warning per batch: zero_volume count<br/>reported even when 0"]
        P --> C1 -->|"pass"| C2 -->|"pass"| C3 -->|"pass"| C4 -->|"pass"| A
        A -.-> W
    end
    B -->|"batch_id task value from<br/>the job / driver"| P

    Q[("&lt;prefix&gt;_quarantine<br/>reject_reason + batch_id<br/>replaced for the replayed batch")]
    C1 -->|"fail: missing_or_unparseable_record<br/>invalid_session_date · invalid_ohlcv"| Q
    C2 -->|"fail: weekend_session"| Q
    C3 -->|"fail: fractional_volume"| Q
    C4 -->|"fail: conflicting_bar_key"| Q

    S[("&lt;prefix&gt;_silver<br/>MERGE on (source, symbol,<br/>bar_interval, bar_date)<br/>Delta CHECK valid_ohlcv")]
    A --> S
    W -. "warned bar is still accepted" .-> S

    S --> M["Monthly rollup<br/>observed_sessions · total_volume<br/>close_change_pct"]
    S --> X["Daily SMA over accepted sessions<br/>sma_50 and sma_200, previous vs current"]
    M --> G1[("&lt;prefix&gt;_gold_monthly")]
    X --> G2[("&lt;prefix&gt;_gold_crossovers<br/>golden_cross · death_cross<br/>published even when empty")]
    Q -. "quarantine never feeds Gold" .-> G1
    Q -. "quarantine never feeds Gold" .-> G2

    subgraph INLINE["Inline Spark checks — synthetic rows, not the live tables"]
        direction TB
        E1["Trace 1 · AAPL 2024-01-06 (Saturday), volume 10.5"]
        E1A["baseline passes → weekend check fails<br/>reason weekend_session only"]
        E1B["goes to quarantine, never to Silver"]
        E2["Trace 2 · AAPL 2024-01-10 (Wednesday), volume 0"]
        E2A["all checks pass → accepted with zero_volume warning"]
        E2B["Silver row → Gold monthly session +1, volume +0"]
        E1 --> E1A --> E1B
        E2 --> E2A --> E2B
    end
```

## Trace 1 — rejected weekend bar (inline check, synthetic rows)

`AAPL 2024-01-06` (a Saturday) with `volume = 10.5`:

1. Baseline checks pass: the date parses, it is inside the requested range, and OHLCV is valid.
2. Weekend check fails → rejected with `weekend_session`. The fractional volume is **not** the
   reason, because the weekend check runs first and each row gets one reason.
3. The row goes to `<prefix>_quarantine` with `reject_reason = 'weekend_session'` and the batch ID.
   It never reaches `<prefix>_silver`, so it cannot affect monthly or crossover results.

## Trace 2 — accepted zero-volume bar (inline check, synthetic rows)

`AAPL 2024-01-10` with `volume = 0`:

1. Baseline checks pass (`volume >= 0`), it is not a weekend, and `0.0 % 1.0 = 0` so the volume is
   whole-valued. No conflict.
2. Accepted, with a `zero_volume` warning. The per-batch `zero_volume` count is reported even when
   the count is 0.
3. The bar is merged into `<prefix>_silver`.
4. In Gold it still contributes: `observed_sessions` counts it as one session and `total_volume`
   adds `0`. It also takes part in the SMA windows, because it is an accepted session.

## Where things go

| Path | Destination | Contents |
| --- | --- | --- |
| Accepted bar | `<prefix>_silver` | One row per `(source, symbol, bar_interval, bar_date)` |
| Rejected bar | `<prefix>_quarantine` | Same columns plus `raw_date`, `reject_reason`, `batch_id`; replaced for the replayed batch |
| Monthly rollup | `<prefix>_gold_monthly` | One row per series and month, from Silver only |
| Crossover event | `<prefix>_gold_crossovers` | One row per golden/death cross, from Silver only |
| Warning | Notebook output | `{zero_volume: N}` for the batch, even when `N = 0` |
