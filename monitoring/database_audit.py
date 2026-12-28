import json
import math

from pathlib import Path
from psycopg.rows import dict_row

from database import get_connection


QUERY_PATH = (
    Path(__file__).resolve().parent
    / "queries"
    / "database_audit.sql"
)


QUALITY_FIELDS = {
    "quality_recent_expected_ids":
        "Number of trade IDs checked in the recent completed range",

    "quality_recent_missing_ids":
        "Missing trade IDs in the recent completed range",

    "quality_quarantined_records":
        "Current total quarantined records",

    "quality_quarantined_records_24h":
        "Quarantined records in the last 24 hours"
}


STORAGE_FIELDS = {
    "storage_database_bytes":
        "Total market database size in bytes",

    "storage_silver_trades_bytes":
        "Silver trades table size including indexes",

    "storage_gold_fact_bytes":
        "Gold fact table size including indexes",

    "storage_streaming_events_bytes":
        "Streaming events table size including indexes"
}


def validate_row(row):

    if row is None:

        raise RuntimeError(
            "Database audit returned no data"
        )

    values = {}

    for field in [*QUALITY_FIELDS, *STORAGE_FIELDS]:

        value = row[field]

        if (
            value is None
            and field == "storage_streaming_events_bytes"
        ):

            values[field] = math.nan

            continue

        if type(value) is not int or value < 0:

            raise ValueError(
                f"Invalid audit metric: {field}"
            )

        values[field] = float(value)

    expected = values[
        "quality_recent_expected_ids"
    ]

    missing = values[
        "quality_recent_missing_ids"
    ]

    if not 1 <= expected <= 10000:

        raise ValueError(
            "Invalid quality check range"
        )

    if missing > expected:

        raise ValueError(
            "Invalid missing trade count"
        )

    if (
        values["quality_quarantined_records_24h"]
        > values["quality_quarantined_records"]
    ):

        raise ValueError(
            "Invalid quarantine count"
        )

    return values


def collect_database_audit():

    query = QUERY_PATH.read_text(
        encoding="utf-8"
    )

    with get_connection() as conn:

        with conn.cursor(row_factory=dict_row) as cursor:

            cursor.execute(
                "SET TRANSACTION READ ONLY"
            )

            cursor.execute(
                "SET LOCAL statement_timeout = '5s'"
            )

            cursor.execute(query)

            row = cursor.fetchone()

    return validate_row(row)


if __name__ == "__main__":

    values = collect_database_audit()

    print(json.dumps(
        {
            name: None if math.isnan(value) else value
            for name, value in values.items()
        },
        indent=2
    ))