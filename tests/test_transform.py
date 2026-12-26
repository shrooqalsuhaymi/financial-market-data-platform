from uuid import uuid4
from datetime import datetime, timezone
from psycopg.types.json import Jsonb

from database import get_connection
from transform import process_batch


def test_transform():

    batch_id = uuid4()
    product = f"TEST-{batch_id.hex}-USD"
    raw_key = f"test/{batch_id}.json"
    now = datetime.now(timezone.utc)

    base = {
        "trade_id": 1,
        "price": "100.50",
        "size": "0.25",
        "side": "buy",
        "time": now.isoformat()
    }

    items = [
        base,
        base.copy(),
        {**base, "trade_id": 2},
        {**base, "trade_id": 2, "price": "200.50"},
        {**base, "trade_id": 3, "price": "abc"},
        {**base, "trade_id": 4}
    ]

    try:

        with get_connection() as conn:

            conn.execute(
                """
                INSERT INTO silver.products
                VALUES (%s, 'TEST', 'USD', 0.00000001, 0.01)
                """,
                (product,)
            )

            conn.execute(
                """
                INSERT INTO staging.ingestion_batches
                    (batch_id, source_id, product_id, raw_file_key)
                VALUES (%s, 'test', %s, %s)
                """,
                (batch_id, product, raw_key)
            )

            with conn.cursor() as cursor:
                cursor.executemany(
                    """
                    INSERT INTO staging.trades
                        (batch_id, record_index, payload, ingested_at)
                    VALUES (%s, %s, %s, %s)
                    """,
                    [
                        (batch_id, i, Jsonb(item), now)
                        for i, item in enumerate(items)
                    ]
                )

        result = process_batch(batch_id)

        expected = {
            "total_records": 6,
            "new_records": 2,
            "duplicate_records": 1,
            "invalid_records": 1,
            "conflict_records": 2,
            "inserted_records": 2,
            "quarantined_records": 3
        }

        assert result == expected, result

        with get_connection() as conn:

            silver_count = conn.execute(
                "SELECT COUNT(*) FROM silver.trades WHERE batch_id = %s",
                (batch_id,)
            ).fetchone()[0]

            rejected = conn.execute(
                """
                SELECT record_index, rejection_reasons
                FROM staging.rejected_trades
                WHERE batch_id = %s
                ORDER BY record_index
                """,
                (batch_id,)
            ).fetchall()

        assert silver_count == 2

        assert rejected == [
            (2, ["conflicting_trade"]),
            (3, ["conflicting_trade"]),
            (4, ["invalid_price"])
        ]

        replay = process_batch(batch_id)

        assert replay["inserted_records"] == 0
        assert replay["quarantined_records"] == 0

        print("PASS: Transformation integration test")
        print("PASS: Quarantine verification")
        print("PASS: Replay verification")

    finally:

        with get_connection() as conn:

            for table in [
                "staging.rejected_trades",
                "silver.trades",
                "silver.ingestion_batches",
                "staging.trades",
                "staging.ingestion_batches"
            ]:
                conn.execute(
                    f"DELETE FROM {table} WHERE batch_id = %s",
                    (batch_id,)
                )

            conn.execute(
                "DELETE FROM silver.products WHERE product_id = %s",
                (product,)
            )


if __name__ == "__main__":
    test_transform()