# Financial Market Data Platform

## Overview

This is my first hands-on data engineering project. My goal is to build a system to collect, store, process, and analyze financial market data.

So far, I have completed data extraction, raw data storage, data transformation, analytical data modeling, and incremental processing.

## Data Source

I chose the Coinbase Exchange API because it provides financial market data that is continuously updated.

I'm currently working with BTC-USD trade data.

## Data Architecture

I chose an ELT approach and divided the data into different layers:

- Bronze: Stores original JSON data in SeaweedFS.
- Staging: Loads raw records into PostgreSQL using JSONB.
- Silver: Stores validated and deduplicated trade data.
- Gold: Stores aggregated data for analysis.

I also added a separate control schema to manage pipeline state.

## Current Implementation

| File | Purpose |
|---|---|
| extract.py | Handles batch, incremental, and historical data extraction. |
| storage.py | Stores and retrieves raw data and ingestion metadata. |
| database.py | Manages PostgreSQL connections. |
| loader.py | Loads raw records into staging. |
| products.py | Retrieves and updates product information. |
| transform.py | Validates and processes batches. |
| state.py | Reads and updates the pipeline watermark. |
| backfill.py | Retrieves and processes historical trade ranges. |
| main.py | Manages batch and incremental pipeline execution. |

## Infrastructure

I used Docker Compose to run SeaweedFS and PostgreSQL.

Docker volumes keep the data after recreating the containers. I also pinned the SeaweedFS image using its digest.

## Data Storage

I chose JSON for raw data storage and organized files by product and ingestion date in UTC.

Example:

```
BTC-USD/year=2026/month=12/day=21/trades_053716548743.json
```

Each batch has an identifier that allows me to track its source file and process it again when needed.

## Incremental Processing

I chose trade ID as the watermark and stored the pipeline state in PostgreSQL.

The pipeline:

1. Reads the saved watermark.
2. Extracts newer trades using cursor-based pagination.
3. Divides the extracted records into batches of up to 3,000 trades.
4. Processes the oldest batch first.
5. Updates the watermark after each successful batch.

If processing fails, the pipeline stops without advancing past the failed batch.

## Historical Backfill

I noticed gaps between trade IDs because the original extraction process used a fixed number of pages.

I implemented a backfill process to retrieve specific historical ranges and fill these gaps without changing the incremental watermark.

## Data Quality

The pipeline checks:

- Data types.
- Missing and invalid values.
- Duplicate records.
- Conflicting records.
- Primary and foreign key constraints.

Invalid and conflicting records are stored in a quarantine table.

## Data Modeling

I chose a star schema for the Gold layer and used dbt to build:

- dim_product
- dim_date
- dim_time
- fact_market_minute

Each fact record represents one product within one minute in UTC.

The fact table includes trade count, trading volume, quote volume, OHLC prices, and VWAP.

I also converted the fact model into an incremental model. It uses the load timestamp to identify affected minutes and recalculates their metrics when new or historical records arrive.

## Testing and Validation

| Test | Result |
|---|---|
| Connection failure and recovery | Passed |
| Raw data integrity and persistence | Passed |
| Database constraints | Passed |
| Data validation and deduplication | Passed |
| Quarantine verification | Passed |
| Watermark state management | 5 checks passed |
| Incremental extraction | 8 unit tests passed |
| Incremental pipeline | 6 unit tests passed |
| Backfill extraction | 5 unit tests passed |
| Historical gap recovery | Passed |
| Late-arriving data | Passed |
| Recovery after checkpoint failure | Passed |
| dbt data tests | 15/15 passed |

## Results

- Processed 52,092 new trades in approximately 60.12 seconds during an incremental run.
- Recovered 83,650 historical trades from four identified gaps.
- Simulated a checkpoint failure after loading 3,000 trades and successfully resumed without inserting them again.
- Updated historical minute-level metrics after receiving late-arriving data.
- Reached 172,377 stored trades with no missing numeric trade IDs within the tested range.

These results are based on local testing.

## Current Limitations

- The pipeline is still executed manually.
- Real-time streaming is not implemented yet.
- Incremental extraction has a configurable page limit.
- Concurrent pipeline execution has not been tested.
- Gold incremental processing assumes sequential loading and transformation.
- Complete historical market coverage has not been verified.
- Performance has not been tested at production scale.

## How to Run

Install the Python dependencies in your virtual environment:

```powershell
python -m pip install -r requirements.txt
```

Create a `.env` file using `.env.example` and set your credentials.

Start the Docker containers:

```powershell
docker compose up -d
```

Initialize the database:

```powershell
Get-ChildItem -Path 'sql/0[1-6]_*.sql','sql/08_create_pipeline_state.sql' |
    Sort-Object Name | ForEach-Object {
        Get-Content $_.FullName | docker compose exec -T postgres psql -U market_user -d financial_market -v ON_ERROR_STOP=1
        if ($LASTEXITCODE -ne 0) {
            throw "Database initialization failed"
        }
    }
```

For a new database, run an initial batch:

```powershell
python main.py --mode batch
```

Initialize the watermark from the existing BTC-USD data:

```powershell
docker compose exec -T postgres psql -U market_user -d financial_market -v ON_ERROR_STOP=1 -c "INSERT INTO control.pipeline_state (source_id, product_id, baseline_trade_id, last_completed_trade_id) SELECT b.source_id, t.product_id, MAX(t.trade_id), MAX(t.trade_id) FROM silver.trades t JOIN silver.ingestion_batches b ON t.batch_id = b.batch_id WHERE b.source_id = 'coinbase' AND t.product_id = 'BTC-USD' GROUP BY b.source_id, t.product_id ON CONFLICT (source_id, product_id) DO NOTHING;"
```

This sets the initial processing boundary. It does not guarantee historical completeness.

Run the incremental pipeline:

```powershell
python main.py --mode incremental
```

Create a separate environment for dbt:

```powershell
python -m venv .venv-dbt
.\.venv-dbt\Scripts\python.exe -m pip install -r requirements-dbt.txt
```

Build the analytical models and run the tests:

```powershell
.\.venv-dbt\Scripts\python.exe -m dotenv -f .env run -- .\.venv-dbt\Scripts\dbt.exe build --project-dir analytics --profiles-dir analytics
```

## Technologies

- Python
- REST API
- PostgreSQL
- SQL
- SeaweedFS
- Docker Compose
- dbt
- Git and GitHub

## Next Steps

- Workflow orchestration using Apache Airflow.
- Real-time streaming.
- Monitoring and reliability improvements.
- Financial data analysis and visualization.

## Project Status

- [x] Data extraction and raw data storage
- [x] Data modeling and transformation
- [x] Incremental pipeline
- [ ] Orchestration
- [ ] Real-time streaming
- [ ] Reliability and monitoring
- [ ] Testing, security, and deployment
- [ ] Financial data analytics
- [ ] Power BI
- [ ] Final documentation

The project is still in progress.