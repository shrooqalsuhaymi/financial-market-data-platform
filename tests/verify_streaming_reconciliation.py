import argparse
import json
import os

from datetime import datetime

from storage import s3
from database import get_connection

from streaming.archive_storage import (
    BLOCK_SIZE,
    generate_archive_key,
    read_block
)


TOPIC = "coinbase.market.events"
PARTITION = 0


def verify(end_offset):

    bucket = os.environ["S3_BUCKET"]
    verified = 0
    blocks = 0

    with get_connection() as conn:

        with conn.cursor() as cursor:

            for start in range(0, end_offset, BLOCK_SIZE):

                end = min(
                    start + BLOCK_SIZE,
                    end_offset
                )

                key = generate_archive_key(
                    TOPIC, PARTITION, start
                )

                document, _ = read_block(
                    s3, bucket, key
                )

                assert document is not None
                assert document["topic"] == TOPIC
                assert document["partition_id"] == PARTITION
                assert document["block_start"] == start

                records = document["records"]

                assert [r["offset"] for r in records] == list(
                    range(start, end)
                )

                cursor.execute("""
                    SELECT kafka_offset, product_id,
                           event_type, received_at,
                           payload, schema_version, source_id

                    FROM streaming.market_events

                    WHERE topic = %s
                      AND partition_id = %s
                      AND kafka_offset >= %s
                      AND kafka_offset < %s

                    ORDER BY kafka_offset
                """, (TOPIC, PARTITION, start, end))

                rows = cursor.fetchall()

                assert len(records) == len(rows)

                for record, row in zip(records, rows):

                    event = json.loads(record["value"])

                    assert record["offset"] == row[0]
                    assert record["key"] == row[1]
                    assert event["product_id"] == row[1]
                    assert event["event_type"] == row[2]
                    assert datetime.fromisoformat(
                        event["received_at"]
                    ) == row[3]
                    assert event["payload"] == row[4]
                    assert event["schema_version"] == row[5]
                    assert event["source"] == row[6]

                    verified += 1

                blocks += 1

            cursor.execute("""
                SELECT COUNT(*)
                FROM streaming.market_events
                WHERE topic = %s AND partition_id = %s
            """, (TOPIC, PARTITION))

            total = cursor.fetchone()[0]

    assert verified == end_offset == total

    print("Archive blocks:", blocks)
    print("Verified events:", verified)
    print("PostgreSQL events:", total)
    print("Missing offsets: 0")
    print("Duplicate offsets: 0")
    print("PASS: Streaming reconciliation")


if __name__ == "__main__":

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--end-offset",
        required=True,
        type=int
    )

    args = parser.parse_args()

    if args.end_offset <= 0:
        raise ValueError("Invalid end offset")

    verify(args.end_offset)