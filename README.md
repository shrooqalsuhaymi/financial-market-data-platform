# Financial Market Data Platform

## Overview

This is my first hands-on data engineering project. My goal is to build a reliable system for real-time financial data.

## Data Source

I chose the Coinbase Exchange API because it provides financial market data that is continuously updated.

I'm currently working with BTC-USD trade data.

## Current Implementation

I divided the extraction script into three functions:

- `extract()`: Sends requests to the API, handles connection errors and timeouts, and retries failed requests.
- `extract_all()`: Uses cursor-based pagination to extract the required number of pages.
- `main()`: Manages the execution of the extraction process.

## Testing and Validation

| Test | Result |
|---|---|
| Duplicate detection | 3,000 trades and 3,000 unique trade IDs |
| Connection failure | Raised an error after three failed attempts |
| Connection recovery | Successfully completed extraction after restoring the connection |

## Current Limitations

- The current version is an initial prototype that only supports batch data extraction.
- Extracted data is not stored permanently.
- Timeout handling has been implemented but has not been tested yet.

## How to Run

Install the dependencies:

```bash
pip install -r requirements.txt
```

Run the extraction script:

```bash
python extract.py
```

## Next Steps

Store the extracted data so it can be accessed and used later.

## Project Status

In progress.