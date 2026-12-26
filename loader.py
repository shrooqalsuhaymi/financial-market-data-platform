from uuid import uuid5, NAMESPACE_URL
from psycopg.types.json import Jsonb
from database import get_connection


def load_to_staging(items, bucket, key, product, ingested_at=None):

    if not items:
        raise ValueError("Empty batch")

    batch_id = uuid5(NAMESPACE_URL, f"s3://{bucket}/{key}")

    records = [
        (batch_id, index, Jsonb(item), ingested_at)
        for index, item in enumerate(items)
    ]

    with get_connection() as conn:
        with conn.cursor() as cursor:

            cursor.execute(
                """
                INSERT INTO staging.ingestion_batches
                    (batch_id, source_id, product_id, raw_file_key)
                VALUES (%s, %s, %s, %s)
                ON CONFLICT (raw_file_key) DO NOTHING
                RETURNING batch_id
                """,
                (batch_id, "coinbase", product, key)
            )

            if cursor.fetchone() is not None:
                cursor.executemany(
                    """
                    INSERT INTO staging.trades
                        (batch_id, record_index, payload, ingested_at)
                    VALUES (%s, %s, %s, %s)
                    """,
                    records
                )

            cursor.execute(
                """
                SELECT COUNT(*)
                FROM staging.trades
                WHERE batch_id = %s
                """,
                (batch_id,)
            )

            count = cursor.fetchone()[0]

            if count != len(items):
                raise ValueError("Batch record count mismatch")

    return batch_id, count