# Data Dictionary

## Overview

This document describes the PostgreSQL schemas, tables, views, and analytical models used in the financial market data platform.

The column names and data types are based on the current database structure.

## Schemas

| Schema | Purpose |
|---|---|
| staging | Raw REST records, validation, and rejected records. |
| silver | Cleaned and validated trade data. |
| gold | Dimensions, financial aggregates, and analytical metrics. |
| control | Incremental pipeline state. |
| streaming | Live market events and trade gap reconciliation. |

Original REST files and archived Kafka events are stored separately in SeaweedFS.

## Staging Layer

### staging.ingestion_batches

Stores metadata about each raw ingestion batch.

| Column | Type | Description |
|---|---|---|
| batch_id | uuid | Ingestion batch identifier. |
| source_id | text | Data source identifier. |
| product_id | text | Trading pair. |
| raw_file_key | text | Location of the original object in storage. |
| staged_at | timestamptz | Time the batch was staged. |

### staging.trades

Stores original trade records before transformation.

| Column | Type | Description |
|---|---|---|
| batch_id | uuid | Associated ingestion batch. |
| record_index | integer | Record position within the batch. |
| payload | jsonb | Original trade record. |
| ingested_at | timestamptz | Ingestion timestamp. |

### staging.rejected_trades

Stores records rejected during validation or conflict detection.

| Column | Type | Description |
|---|---|---|
| batch_id | uuid | Associated ingestion batch. |
| record_index | integer | Record position within the batch. |
| product_id | text | Trading pair. |
| source_id | text | Data source identifier. |
| raw_file_key | text | Original storage object. |
| payload | jsonb | Rejected record. |
| ingested_at | timestamptz | Original ingestion timestamp. |
| rejection_reasons | array | Reasons the record was rejected. |
| rejected_at | timestamptz | Rejection timestamp. |

### Staging Views

| View | Purpose |
|---|---|
| staging.v_trades_typed | Extracts typed trade fields from JSON records. |
| staging.v_trades_validated | Adds validation results and rejection reasons. |
| staging.v_trades_classified | Adds row ranking and deduplication status. |

The views retain the original payload and batch information so records can be traced back to their source.

## Silver Layer

### silver.ingestion_batches

Stores processed batch metadata.

| Column | Type | Description |
|---|---|---|
| batch_id | uuid | Ingestion batch identifier. |
| source_id | text | Data source identifier. |
| raw_file_key | text | Original storage object. |

### silver.products

Stores product reference information.

| Column | Type | Description |
|---|---|---|
| product_id | text | Trading pair identifier, such as BTC-USD. |
| base_currency | text | Currency being traded. |
| quote_currency | text | Currency used to quote the price. |
| base_increment | numeric | Product base quantity increment. |
| quote_increment | numeric | Product quote price increment. |

### silver.trades

Stores validated and deduplicated REST trade records.

Grain: one trade per product and trade ID.

| Column | Type | Description |
|---|---|---|
| trade_id | bigint | Positive exchange trade identifier. |
| product_id | text | Trading pair identifier. |
| price | numeric | Trade price. |
| size | numeric | Traded base currency quantity. |
| side | text | Trade side as provided by the source. |
| trade_time | timestamptz | Exchange trade timestamp. |
| ingested_at | timestamptz | Original ingestion timestamp. |
| loaded_at | timestamptz | Time the record was loaded into Silver. |
| batch_id | uuid | Associated ingestion batch. |

Silver is the authoritative trade data used by the analytical models.

## Control Layer

### control.pipeline_state

Stores incremental processing state per source and product.

| Column | Type | Description |
|---|---|---|
| source_id | text | Data source identifier. |
| product_id | text | Trading pair identifier. |
| baseline_trade_id | bigint | Initial processing boundary. |
| last_completed_trade_id | bigint | Latest successfully completed trade ID. |
| updated_at | timestamptz | Last state update timestamp. |

The watermark advances after successful batch processing.

Historical backfill does not change the incremental watermark.

## Gold Layer

### gold.dim_product

Grain: one product.

| Column | Type | Description |
|---|---|---|
| product_id | text | Trading pair identifier. |
| base_currency | text | Base currency. |
| quote_currency | text | Quote currency. |

### gold.dim_date

Grain: one calendar date.

| Column | Type | Description |
|---|---|---|
| date_id | integer | Date identifier in YYYYMMDD format. |
| date | date | Calendar date. |
| year | integer | Calendar year. |
| month | integer | Calendar month. |
| day | integer | Day of the month. |
| day_of_week | integer | ISO day of week, Monday to Sunday. |

### gold.dim_time

Grain: one minute of the day.

| Column | Type | Description |
|---|---|---|
| time_id | integer | Minute of the day, from 0 to 1439. |
| hour | integer | Hour, from 0 to 23. |
| minute | integer | Minute, from 0 to 59. |

### gold.fact_market_minute

Grain: one product per UTC minute.

| Column | Type | Description |
|---|---|---|
| product_id | text | Product dimension identifier. |
| date_id | integer | Date dimension identifier. |
| time_id | integer | Time dimension identifier. |
| minute_start_utc | timestamp | Beginning of the UTC minute. |
| trade_count | bigint | Number of trades. |
| trading_volume | numeric | Total traded base currency volume. |
| quote_volume | numeric | Sum of trade price multiplied by size. |
| open_price | numeric | First trade price in the minute. |
| high_price | numeric | Highest trade price. |
| low_price | numeric | Lowest trade price. |
| close_price | numeric | Last trade price in the minute. |
| vwap | numeric | Volume-weighted average price. |
| last_trade_loaded_at | timestamptz | Latest Silver load timestamp in the minute. |

The fact model is incremental and recalculates affected minutes when additional trades are loaded.

### gold.market_minute_metrics

This view extends the minute fact with additional financial metrics.

It retains all columns from `fact_market_minute` and adds:

| Column | Type | Description |
|---|---|---|
| previous_minute_start_utc | timestamp | Previous observed minute. |
| previous_close_price | numeric | Previous observed closing price. |
| close_to_close_return_pct | numeric | Percentage change between closing prices. |
| log_return | numeric | Logarithmic return between eligible consecutive minutes. |
| price_range_pct | numeric | Percentage price range within the minute. |
| average_trade_size | numeric | Average base currency quantity per trade. |
| average_trade_notional | numeric | Average quote currency value per trade. |

This view is used by the Power BI semantic model.

### gold.fact_market_hour

Grain: one product per UTC hour.

Hour-specific columns:

| Column | Type | Description |
|---|---|---|
| product_id | text | Trading pair identifier. |
| date_id | integer | Date dimension identifier. |
| time_id | integer | Time dimension identifier. |
| hour_start_utc | timestamp | Beginning of the UTC hour. |

The expected number of minute buckets is 60 per complete hour.

### gold.fact_market_day

Grain: one product per UTC calendar day.

Day-specific columns:

| Column | Type | Description |
|---|---|---|
| product_id | text | Trading pair identifier. |
| date_id | integer | Date dimension identifier. |
| day_start_utc | timestamp | Beginning of the UTC day. |

The expected number of minute buckets is 1440 per complete day.

### Shared Hourly and Daily Metrics

Both views contain the following financial and coverage metrics.

| Column | Type | Description |
|---|---|---|
| observed_minutes | bigint | Number of available minute buckets. |
| expected_minutes | integer | Expected number of minute buckets. |
| coverage_pct | numeric | Observed coverage as a percentage. |
| has_all_minute_buckets | boolean | Whether every expected minute bucket exists. |
| trade_count | numeric | Total number of trades in the period. |
| trading_volume | numeric | Total traded base currency volume. |
| quote_volume | numeric | Total traded quote currency volume. |
| open_price | numeric | First observed opening price. |
| high_price | numeric | Highest observed price. |
| low_price | numeric | Lowest observed price. |
| close_price | numeric | Last observed closing price. |
| vwap | numeric | Total quote volume divided by base volume. |
| observed_price_change_pct | numeric | Percentage price change over the observed period. |
| average_trades_per_minute | numeric | Trade count divided by observed minutes. |
| return_observation_count | bigint | Number of available return observations. |
| volatility_pct | numeric | Sample volatility of minute log returns, expressed as a percentage. |

## Streaming Layer

### streaming.market_events

Stores Kafka market events and their original payloads.

Grain: one Kafka event per topic, partition, and offset.

| Column | Type | Description |
|---|---|---|
| topic | text | Kafka topic. |
| partition_id | integer | Kafka partition. |
| kafka_offset | bigint | Kafka message offset. |
| schema_version | smallint | Event envelope version. |
| source_id | text | Market data source. |
| product_id | text | Trading pair identifier. |
| event_type | text | Market event type. |
| received_at | timestamptz | Event reception timestamp. |
| payload | jsonb | Original event payload. |
| stored_at | timestamptz | Database storage timestamp. |

### streaming.v_trades_typed

Extracts typed trade fields from streaming events.

| Column | Type | Description |
|---|---|---|
| topic | text | Kafka topic. |
| partition_id | integer | Kafka partition. |
| kafka_offset | bigint | Kafka offset. |
| product_id | text | Trading pair identifier. |
| received_at | timestamptz | Event reception timestamp. |
| stored_at | timestamptz | Database storage timestamp. |
| trade_id | bigint | Exchange trade identifier. |
| price | numeric | Trade price. |
| size | numeric | Traded base currency quantity. |
| side | text | Trade side as reported by the source. |
| trade_time | timestamptz | Exchange trade timestamp. |

### streaming.v_live_trades

Provides typed and deduplicated live trade data.

It retains the typed trade columns and adds:

| Column | Type | Description |
|---|---|---|
| quote_volume | numeric | Trade price multiplied by size. |
| arrival_delay_ms | numeric | Delay between trade time and event reception in milliseconds. |
| event_count | bigint | Number of associated event records. |
| has_conflict | boolean | Whether conflicting trade records were detected. |

### streaming.v_trade_gaps

Identifies missing numeric trade ID ranges in live data.

| Column | Type | Description |
|---|---|---|
| product_id | text | Trading pair identifier. |
| gap_start | bigint | First missing trade ID. |
| gap_end | bigint | Last missing trade ID. |
| gap_size | bigint | Number of missing IDs in the range. |

### streaming.v_gap_reconciliation

Checks whether streaming trade gaps are covered by REST data in Silver.

It retains the gap columns and adds:

| Column | Type | Description |
|---|---|---|
| rest_trades | bigint | REST trades found within the gap. |
| uncovered_ids | bigint | IDs not yet covered by REST data. |
| recovery_status | text | Gap reconciliation status. |

## Data Conventions

- Analytical time buckets are expressed in UTC.
- `timestamp` refers to PostgreSQL timestamp without time zone.
- `timestamptz` refers to PostgreSQL timestamp with time zone.
- Financial values use numeric database types.
- For BTC-USD, trading volume is expressed in BTC and quote volume is expressed in USD.
- Coverage percentages describe minute-bucket availability, not guaranteed completeness of all exchange trades.
- Volatility is based on observed minute returns and is not annualized.
- The REST path is authoritative for analytics, while streaming data represents provisional live observations.

## Related Documentation

- [Financial Analytics](financial_analytics.md)
- [Project Overview](../README.md)
- [Security Audit](../security/README.md)

For more details about data types, constraints, and metric calculations, see the SQL files and dbt models.