from pathlib import Path
from uuid import UUID
from argparse import ArgumentParser
from psycopg.rows import dict_row
from database import get_connection


SQL_PATH = Path(__file__).resolve().parent / "sql" / "07_process_batch.sql"


def process_batch(batch_id):
    batch_id = UUID(str(batch_id))
    query = SQL_PATH.read_text(encoding="utf-8")

    with get_connection() as conn:
        with conn.cursor(row_factory=dict_row) as cursor:

            cursor.execute("SET LOCAL statement_timeout = '30s'")
            cursor.execute("SET LOCAL lock_timeout = '5s'")
        
            cursor.execute(
                """
                SELECT source_id, product_id, raw_file_key
                FROM staging.ingestion_batches
                WHERE batch_id = %s
                FOR UPDATE
                """,
                (batch_id,)
            )

            batch = cursor.fetchone()

            if batch is None:
                raise ValueError("Batch not found")

            cursor.execute(
                """
                SELECT 1
                FROM silver.products
                WHERE product_id = %s
                """,
                (batch["product_id"],)
            )

            if cursor.fetchone() is None:
                raise ValueError("Product not found")

            cursor.execute(
                """
                SELECT COUNT(*) AS record_count
                FROM staging.trades
                WHERE batch_id = %s
                """,
                (batch_id,)
            )

            expected_count = cursor.fetchone()["record_count"]

            cursor.execute(
                """
                INSERT INTO silver.ingestion_batches (
                    batch_id, source_id, raw_file_key
                )
                VALUES (%s, %s, %s)
                ON CONFLICT (batch_id) DO NOTHING
                """,
                (
                    batch_id,
                    batch["source_id"],
                    batch["raw_file_key"]
                )
            )

            cursor.execute(query, (batch_id,))
            stats = cursor.fetchone()

            classified_count = (
                stats["new_records"]
                + stats["duplicate_records"]
                + stats["invalid_records"]
                + stats["conflict_records"]
            )

            if expected_count == 0 or stats["total_records"] != expected_count:
                raise ValueError("Batch count mismatch")

            if classified_count != expected_count:
                raise ValueError("Classification count mismatch")

            if stats["inserted_records"] != stats["new_records"]:
                raise ValueError("Inserted records mismatch")

    return stats


if __name__ == "__main__":
    parser = ArgumentParser()
    parser.add_argument("batch_id")
    args = parser.parse_args()

    result = process_batch(args.batch_id)

    for key, value in result.items():
        print(f"{key}: {value}")