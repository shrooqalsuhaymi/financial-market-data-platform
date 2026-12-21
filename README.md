# Financial Market Data Platform

## Overview

This is my first hands-on data engineering project. My goal is to build a system to collect, store, process, and analyze financial market data.

So far, I have completed the data extraction and storage phase using the Coinbase API and SeaweedFS. I also checked that the retrieved data matches the original data.

## Data Source

I chose the Coinbase Exchange API because it provides financial market data that is continuously updated.

I'm currently working with BTC-USD trade data.

## Current Implementation

I divided the project into three main Python files:

### extract.py

- `extract()`: Sends requests to the API and handles connection errors and timeouts.
- `extract_all()`: Uses cursor-based pagination to extract multiple pages of data.

### storage.py

- `save_raw_data()`: Converts the extracted data to JSON and stores it in SeaweedFS.
- `read_raw_data()`: Reads the stored data.
- `generate_key()`: Generates a storage path based on the product, date, and time in UTC.

### main.py

Connects the extraction and storage processes and checks if the retrieved data matches the original data.

## Infrastructure

I used Docker Compose to run SeaweedFS and PostgreSQL.

I'm currently using SeaweedFS to store raw data. I will use PostgreSQL in the next phase.

I also used Docker volumes to keep the data after recreating the containers and pinned the SeaweedFS image using its digest.

## Data Storage

I chose to store the raw data in JSON format and organize it by product and date.

Example:

```
BTC-USD/year=2026/month=12/day=21/trades_053716548743.json
```

I used timestamps in the file names to reduce the chance of overwriting previous batches.

## Testing and Validation

| Test | Result |
|---|---|
| Duplicate detection | 3,000 trades and 3,000 unique trade IDs in the tested batch |
| Connection failure | Raised an error after three failed attempts |
| Connection recovery | Successfully completed extraction after restoring the connection |
| Data storage | Successfully stored 3,000 trades |
| Data retrieval | Successfully retrieved 3,000 trades |
| Data integrity | Original and retrieved data matched |
| Data persistence | Retrieved the data after recreating the container |
| Invalid credentials | Request was rejected |

## Current Limitations

- The current version only supports batch data extraction.
- Incremental extraction is not implemented yet.
- Duplicate trades across different batches are not handled yet.
- Timeout handling has been implemented but has not been tested yet.
- All tests were done manually.

## How to Run

Install the dependencies:

```bash
pip install -r requirements.txt
```

Create a `.env` file using `.env.example` and set your credentials.

Start the Docker containers:

```bash
docker compose up -d
```

Run the pipeline:

```bash
python main.py
```

Example output:

```
Extracted trades: 3000
Storage key: BTC-USD/year=2026/month=12/day=21/trades_053716548743.json
HTTP Status: 200
Retrieved trades: 3000
Data matches: True
```

## Next Steps

Design the database tables, transform the raw data, and load it into PostgreSQL.

## Project Status

Data extraction and raw data storage completed.

The project is still in progress.