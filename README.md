# Financial Market Data Platform

## Overview

This is my first hands-on data engineering project. My goal is to build a system to collect, store, process, and analyze financial market data.

So far, I have completed data extraction, raw data storage, data transformation, analytical data modeling, incremental processing, and workflow orchestration.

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
| orchestration/dags/financial_market_pipeline.py | Schedules and manages pipeline execution. |
| orchestration/generate_secrets.py | Generates missing Airflow configuration secrets. |

## Infrastructure

I used Docker Compose to run SeaweedFS, PostgreSQL, and Apache Airflow.

I separated the Airflow configuration into another Compose file to keep orchestration separate from the existing data infrastructure.

I also used a separate PostgreSQL database for Airflow metadata.

Docker volumes keep the data after recreating the containers. I pinned the SeaweedFS image using its digest.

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
2. Checks the latest available trade.
3. Selects an extraction window.
4. Divides the extracted records into batches of up to 3,000 trades.
5. Processes the oldest batch first.
6. Updates the watermark after each successful batch.

If processing fails, the pipeline stops without advancing past the failed batch.

## Bounded Catch-up

While preparing the pipeline for automated execution, I found that more than 330,000 trade IDs had accumulated since the previous run.

The existing extraction process had a page limit and could not reach the saved watermark in a single run.

Instead of increasing the page limit, I implemented bounded catch-up using historical trade ranges.

The pipeline currently processes up to 30,000 new trades per run and continues from the saved watermark during the next run.

Unexpected gaps in trade IDs cause the extraction to stop.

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

## Workflow Orchestration

I used Apache Airflow with LocalExecutor because it fits the current project size and local environment.

The DAG contains two tasks:

```
ingest_incremental
        |
        v
    build_gold
```

The first task extracts, stores, and processes new trades.

The second task updates the analytical models and runs dbt data tests after successful ingestion.

The DAG runs every five minutes and allows only one active run at a time.

I configured task retries and execution timeouts to handle failures and prevent tasks from running indefinitely.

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
| Extraction window selection | 6 unit tests passed |
| Historical gap recovery | Passed |
| Late-arriving data | Passed |
| Recovery after checkpoint failure | Passed |
| dbt data tests | 15/15 passed |
| Manual DAG execution | Passed |
| Scheduled DAG execution | Passed |
| Airflow task retry and recovery | Passed |
| Silver and Gold reconciliation | Passed |

## Results

- Processed 52,092 new trades in approximately 60.12 seconds during an incremental run.
- Recovered 83,650 historical trades from four identified gaps.
- Simulated a checkpoint failure after loading 3,000 trades and successfully resumed without inserting them again.
- Updated historical minute-level metrics after receiving late-arriving data.
- Processed 30,000 trades in approximately 35.52 seconds using bounded catch-up.
- Successfully tested manual and scheduled Airflow runs.
- Simulated an Airflow task failure and verified successful recovery on the second attempt.
- Reached 412,377 stored trades with no missing numeric trade IDs within the tested range.
- Verified that the total trade count in Silver matched Gold.

These results are based on local testing.

## Current Limitations

- Real-time streaming is not implemented yet.
- Large backlogs may require multiple scheduled runs.
- Extraction currently relies on continuous numeric trade IDs.
- Concurrent execution outside Airflow has not been tested.
- Gold incremental processing assumes sequential loading and transformation.
- Airflow authentication is configured for local development.
- Complete historical market coverage has not been verified.
- Performance has not been tested at production scale.

## How to Run

### Initial Setup

Install the Python dependencies in your virtual environment:

```powershell
python -m pip install -r requirements.txt
```

Create a `.env` file using `.env.example` and set your database and storage credentials.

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

### Manual Execution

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

### Automated Execution with Airflow

Complete the initial setup before starting Airflow.

Generate the Airflow configuration secrets:

```powershell
python orchestration/generate_secrets.py
```

Build the Airflow image:

```powershell
docker compose -f compose.yaml -f compose.airflow.yaml build airflow-scheduler
```

Start the Airflow services:

```powershell
docker compose -f compose.yaml -f compose.airflow.yaml up -d
```

Open the Airflow interface at:

```
http://localhost:8080
```

Log in with the admin user. The generated password can be retrieved locally using:

```powershell
docker compose -f compose.yaml -f compose.airflow.yaml exec airflow-api-server cat /opt/airflow/config/passwords.json
```

Do not share the generated password.

Enable `financial_market_pipeline` to start scheduled execution.

Do not run the pipeline manually while an Airflow run is active.

To stop automated execution, pause the DAG and wait for the active run to finish.

## Technologies

- Python
- REST API
- PostgreSQL
- SQL
- SeaweedFS
- Docker Compose
- dbt
- Apache Airflow
- Git and GitHub

## Next Steps

- Real-time streaming.
- Monitoring and reliability improvements.
- Testing, security, and deployment.
- Financial data analysis and visualization.

## Project Status

- [x] Data extraction and raw data storage
- [x] Data modeling and transformation
- [x] Incremental pipeline
- [x] Orchestration
- [ ] Real-time streaming
- [ ] Reliability and monitoring
- [ ] Testing, security, and deployment
- [ ] Financial data analytics
- [ ] Power BI
- [ ] Final documentation

The project is still in progress.