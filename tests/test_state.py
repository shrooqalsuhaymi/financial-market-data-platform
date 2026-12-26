from uuid import uuid4

from database import get_connection
from state import get_watermark, advance_watermark


def test_pipeline_state():
    source = "test"
    product = f"TEST-{uuid4()}"

    with get_connection() as connection:
        with connection.cursor() as cursor:
            cursor.execute(
                """
                INSERT INTO control.pipeline_state (
                    source_id,
                    product_id,
                    baseline_trade_id,
                    last_completed_trade_id
                )
                VALUES (%s, %s, 100, 100)
                """,
                (source, product)
            )

    try:
        assert get_watermark(source, product) == 100
        print("PASS: Watermark retrieval")

        assert advance_watermark(source, product, 100, 120) == 120
        assert get_watermark(source, product) == 120
        print("PASS: Watermark advancement")

        try:
            advance_watermark(source, product, 120, 110)
        except ValueError:
            print("PASS: Backward update rejected")
        else:
            raise AssertionError("Backward update was accepted")

        try:
            advance_watermark(source, product, 100, 130)
        except RuntimeError:
            print("PASS: Stale update rejected")
        else:
            raise AssertionError("Stale update was accepted")

        assert get_watermark(source, product) == 120
        print("PASS: Watermark remains correct")

    finally:
        with get_connection() as connection:
            with connection.cursor() as cursor:
                cursor.execute(
                    """
                    DELETE FROM control.pipeline_state
                    WHERE source_id = %s AND product_id = %s
                    """,
                    (source, product)
                )


if __name__ == "__main__":
    test_pipeline_state()