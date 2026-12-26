# Financial Market Data Platform

## Overview

This is my first hands-on data engineering project. My goal is to build a system to collect, store, process, and analyze financial market data.

So far, I have completed data extraction, raw data storage, data transformation, and analytical data modeling.

## Data Source

I chose the Coinbase Exchange API because it provides financial market data that is continuously updated.

I'm currently working with BTC-USD trade data.

## Data Architecture

I chose an ELT approach and divided the data into different layers:

- Bronze: Stores the original JSON data in SeaweedFS.
- Staging: Loads raw records into PostgreSQL using JSONB.
- Silver: Stores validated and deduplicated trade data.
- Gold: Stores aggregated data for analysis.

## Current Implementation

| File | Purpose |
|---|---|
| extract.py | Extracts data using cursor-based pagination and handles request failures. |
| storage.py | Stores and retrieves raw data and ingestion metadata. |
| database.py | Manages PostgreSQL connections. |
| loader.py | Loads raw records into the staging tables. |
| products.py | Retrieves and updates product information. |
| transform.py | Processes batches, validates records, and handles duplicates and conflicts. |
| main.py | Connects the extraction, storage, loading, and transformation processes. |

## Infrastructure

I used Docker Compose to run SeaweedFS and PostgreSQL.

I also used Docker volumes to keep the data after recreating the containers and pinned the SeaweedFS image using its digest.

## Data Storage

I chose JSON for raw data storage and organized the files by product and ingestion date in UTC.

Example:

```
BTC-USD/year=2026/month=12/day=21/trades_053716548743.json
```

Each batch has an identifier that allows me to track its source file and process it again when needed.

## Data Quality

I implemented several checks before loading data into Silver:

- Data type validation.
- Missing and invalid value detection.
- Duplicate detection.
- Conflicting record detection.
- Primary and foreign key constraints.

Invalid and conflicting records are stored in a separate quarantine table.

## Data Modeling

I chose a star schema for the Gold layer and used dbt to build the following models:

- dim_product
- dim_date
- dim_time
- fact_market_minute

Each fact record represents one product within one minute in UTC.

The fact table includes:

- Trade count
- Trading volume
- Quote volume
- Open, high, low, and close prices (OHLC)
- Volume-weighted average price (VWAP)

## Testing and Validation

| Test | Result |
|---|---|
| Connection failure and recovery | Passed |
| Raw data integrity | Passed |
| Data persistence | Passed |
| Invalid storage credentials | Rejected |
| Database constraints | Passed |
| Data validation | Passed |
| Deduplication and conflict detection | Passed |
| Batch replay | No duplicate trades inserted |
| Quarantine verification | Passed |
| dbt data tests | 15/15 passed |
| Pipeline integration | Passed |

I also verified that the aggregated trade counts and financial metrics in Gold match the trade data in Silver.

## Performance

During integration testing, the pipeline extracted, stored, and processed a batch of 3,000 trades in approximately 9.71 seconds.

The following dbt build completed four models and fifteen tests in 2.09 seconds.

These results are from local testing with a limited data volume.

## Current Limitations

- The pipeline currently uses batch extraction and manual execution.
- Incremental extraction is not implemented yet.
- Gold tables are rebuilt on each dbt run.
- Real-time streaming is not implemented yet.
- Complete historical market coverage has not been verified.
- Performance has not been tested at scale.
- API timeout handling has not been tested directly.

## How to Run

Install the Python dependencies:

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
Get-ChildItem sql/0[1-6]_*.sql | Sort-Object Name | ForEach-Object {
    Get-Content $_.FullName | docker compose exec -T postgres psql -U market_user -d financial_market -v ON_ERROR_STOP=1
    if ($LASTEXITCODE -ne 0) {
        throw "Database initialization failed"
    }
}
```

Run the pipeline:

```powershell
python main.py
```

Create a separate environment for dbt:

```powershell
python -m venv .venv-dbt
.\.venv-dbt\Scripts\python.exe -m pip install -r requirements-dbt.txt
```

Build the analytical models and run the dbt tests:

```powershell
.\.venv-dbt\Scripts\python.exe -m dotenv -f .env run -- .\.venv-dbt\Scripts\dbt.exe build --project-dir analytics --profiles-dir analytics
```

## Technologies

- Python
- REST API
- PostgreSQL
- SQL
- SeaweedFS (S3-compatible object storage)
- Docker Compose
- dbt
- Git and GitHub

## Next Steps

- Incremental data extraction and processing.
- Pipeline state management and recovery.
- Workflow orchestration.
- Real-time streaming.
- Monitoring and financial data analysis.

## Project Status

- [x] Data extraction and raw data storage
- [x] Data modeling and transformation
- [ ] Incremental pipeline
- [ ] Orchestration
- [ ] Real-time streaming
- [ ] Reliability and monitoring
- [ ] Testing, security, and deployment
- [ ] Financial data analytics
- [ ] Power BI
- [ ] Final documentation

The project is still in progress.