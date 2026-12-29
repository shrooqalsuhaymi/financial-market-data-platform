# Financial Market Analytics

## Analysis Scope

- Market: Coinbase BTC-USD
- Snapshot date: 2026-12-29 (UTC)
- Data layer: PostgreSQL Gold
- Transformation framework: dbt
- Analytical grains: minute, hour, and day

## Dataset Overview

| Metric | Value |
| --- | ---: |
| Observed minute buckets | 4,660 |
| Recorded trades | 3,013,756 |
| Base trading volume (BTC) | 25,269.5405 |
| Quote trading volume (USD) | 1,236,549,434.36 |
| Average trades per observed minute | 646.73 |

## Analytical Models

- `fact_market_minute`: minute-level OHLCV and VWAP.
- `market_minute_metrics`: price returns, log returns,
  price ranges and average trade metrics.
- `fact_market_hour`: hourly market aggregation.
- `fact_market_day`: daily market aggregation.

## KPI Definitions

- Trade count: number of recorded trades.
- Base volume: sum of trade sizes in BTC.
- Quote volume: sum of price multiplied by trade size in USD.
- VWAP: total quote volume divided by total base volume.
- OHLC: observed opening, highest, lowest and closing prices.
- Price change: percentage change from observed opening
  to observed closing price.
- Volatility: sample standard deviation of contiguous
  one-minute log returns, expressed as a percentage.
  This measure is not annualized.
- Market activity: trades per observed minute.
- Coverage: observed minute buckets divided by expected
  minute buckets.

## Daily Market Activity

| UTC date | Coverage | Trades | BTC volume | USD volume |
| --- | ---: | ---: | ---: | ---: |
| 2026-12-26 | 53.82% | 371,994 | 2,250.6184 | 111,051,671.79 |
| 2026-12-27 | 100.00% | 832,615 | 7,417.3898 | 368,367,544.73 |
| 2026-12-28 | 100.00% | 1,097,658 | 11,193.3621 | 543,166,801.47 |
| 2026-12-29 | 69.79% | 711,489 | 4,408.1703 | 213,963,416.36 |

## Price and Volatility Analysis

| UTC date | Open | Close | VWAP | Price change | Volatility |
| --- | ---: | ---: | ---: | ---: | ---: |
| 2026-12-26 | 49,349.15 | 49,303.86 | 49,342.74 | -0.0918% | 0.041680% |
| 2026-12-27 | 49,303.85 | 49,249.08 | 49,662.69 | -0.1111% | 0.059838% |
| 2026-12-28 | 49,249.08 | 48,964.52 | 48,525.80 | -0.5778% | 0.069556% |
| 2026-12-29 | 48,964.52 | 48,081.49 | 48,537.92 | -1.8034% | 0.067098% |

## Hourly Market Activity

The busiest observed hour among hours containing all
60 minute buckets was 2026-12-28 13:00 UTC.

- Recorded trades: 91,051
- Base volume: 616.7988 BTC
- Quote volume: 29,986,238.48 USD
- Volatility: 0.124181%

## Key Findings

Comparing December 27 and December 28:

- Recorded trade count increased by 31.83%.
- Base trading volume increased by 50.91%.
- Quote trading volume increased by 47.45%.
- Daily VWAP decreased by 2.29%.
- Measured volatility increased by 16.24%.

The observed market experienced higher trading activity,
larger recorded volume and greater price variability on
December 28 compared with December 27.

These findings are descriptive and do not establish
causation or predict future market performance.

## Data Quality and Validation

The analytical models were validated through dbt integration
tests in GitHub Actions and a local build against the
project database.

Local selected analytics build:

- Three analytical views created successfully.
- One reconciliation and KPI validation test passed.
- PASS=4, WARN=0, ERROR=0, SKIP=0.

Validation covers:

- Aggregation reconciliation.
- Duplicate detection.
- OHLC and VWAP consistency.
- Trading volume and trade counts.
- Temporal coverage.
- Price returns and volatility.
- Exclusion of returns across missing minute buckets.

Airflow DAG scheduling was restored after deployment.

## Limitations

- The first and latest calendar days are partial observations.
- Minute coverage does not prove that every exchange trade
  was collected.
- Reported values are calculated from the available
  Coinbase BTC-USD records, not the entire cryptocurrency
  market.
- Trading volume in USD represents recorded trade notional,
  not market capitalization or revenue.
- Displayed totals may differ slightly from sums of rounded
  daily values.