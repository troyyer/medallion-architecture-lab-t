
## Bronze snapshots for the batch

| source | symbol | requested_from | requested_to_exclusive | fetched_at | payload_chars |
| --- | --- | --- | --- | --- | --- |
| yahoo | AAPL | 2024-12-01 | 2026-01-01 | 2026-12-27T03:06:17.788549+00:00 | 41385 |
| yahoo | MSFT | 2024-12-01 | 2026-01-01 | 2026-12-27T03:06:17.788549+00:00 | 40829 |
| yahoo | NVDA | 2024-12-01 | 2026-01-01 | 2026-12-27T03:06:17.788549+00:00 | 41760 |

## Silver: accepted bars per ticker (published table)

| source | symbol | accepted_bars | first_date | last_date |
| --- | --- | --- | --- | --- |
| yahoo | AAPL | 271 | 2024-12-02 | 2025-12-31 |
| yahoo | MSFT | 271 | 2024-12-02 | 2025-12-31 |
| yahoo | NVDA | 271 | 2024-12-02 | 2025-12-31 |

## Silver: sample rows per ticker

| source | symbol | bar_interval | bar_date | open | high | low | close | volume | rn |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| yahoo | AAPL | 1d | 2025-12-31 | 273.05999755859375 | 273.67999267578125 | 271.75 | 271.8599853515625 | 2.72936E7 | 1 |
| yahoo | AAPL | 1d | 2025-12-30 | 272.80999755859375 | 274.0799865722656 | 272.2799987792969 | 273.0799865722656 | 2.21396E7 | 2 |
| yahoo | AAPL | 1d | 2025-12-29 | 272.69000244140625 | 274.3599853515625 | 272.3500061035156 | 273.760009765625 | 2.37152E7 | 3 |
| yahoo | MSFT | 1d | 2025-12-31 | 487.8399963378906 | 488.1400146484375 | 483.29998779296875 | 483.6199951171875 | 1.56016E7 | 1 |
| yahoo | MSFT | 1d | 2025-12-30 | 485.92999267578125 | 489.67999267578125 | 485.5 | 487.4800109863281 | 1.39445E7 | 2 |
| yahoo | MSFT | 1d | 2025-12-29 | 484.8599853515625 | 488.3500061035156 | 484.17999267578125 | 487.1000061035156 | 1.08934E7 | 3 |
| yahoo | NVDA | 1d | 2025-12-31 | 189.57000732421875 | 190.55999755859375 | 186.49000549316406 | 186.5 | 1.201005E8 | 1 |
| yahoo | NVDA | 1d | 2025-12-30 | 188.24000549316406 | 188.99000549316406 | 186.92999267578125 | 187.5399932861328 | 9.76873E7 | 2 |
| yahoo | NVDA | 1d | 2025-12-29 | 187.7100067138672 | 188.75999450683594 | 185.91000366210938 | 188.22000122070312 | 1.200061E8 | 3 |

## Quarantine for the batch: counts by reason

| reject_reason | rows |
| --- | --- |

## Zero-volume bars in Silver (warning count for the batch)

| symbol | zero_volume_bars |
| --- | --- |

## Gold monthly vs Silver for one ticker and month (AAPL, 2025-03)

| gold_sessions | silver_sessions | gold_volume | silver_volume |
| --- | --- | --- | --- |
| 21 | 21 | 1.1152395E9 | 1.1152395E9 |

## Gold crossovers: events

| source | symbol | bar_interval | bar_date | sma_50 | sma_200 | signal_type |
| --- | --- | --- | --- | --- | --- | --- |

## Gold crossovers: counts by signal

| signal_type | events |
| --- | --- |

## Silver duplicate bar keys (must be empty)

| source | symbol | bar_interval | bar_date | n |
| --- | --- | --- | --- | --- |

## Table row counts

| table_name | rows |
| --- | --- |
| bronze | 3 |
| silver | 813 |
| quarantine | 0 |
| gold_monthly | 39 |
| gold_crossovers | 0 |
