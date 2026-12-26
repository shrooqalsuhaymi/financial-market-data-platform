from database import get_connection


def get_watermark(source_id, product_id):
    with get_connection() as connection:
        with connection.cursor() as cursor:
            cursor.execute(
                """
                SELECT last_completed_trade_id
                FROM control.pipeline_state
                WHERE source_id = %s
                  AND product_id = %s
                """,
                (source_id, product_id)
            )

            result = cursor.fetchone()

            if result is None:
                raise ValueError("Pipeline state not found")

            return result[0]


def advance_watermark(
    source_id, product_id, expected_watermark, new_watermark
):
    if new_watermark <= expected_watermark:
        raise ValueError("Watermark must move forward")

    with get_connection() as connection:
        with connection.cursor() as cursor:
            cursor.execute(
                """
                UPDATE control.pipeline_state
                SET last_completed_trade_id = %s,
                    updated_at = CURRENT_TIMESTAMP
                WHERE source_id = %s
                  AND product_id = %s
                  AND last_completed_trade_id = %s
                RETURNING last_completed_trade_id
                """,
                (
                    new_watermark,
                    source_id,
                    product_id,
                    expected_watermark
                )
            )

            result = cursor.fetchone()

            if result is None:
                raise RuntimeError("Pipeline state missing or changed")

            return result[0]


if __name__ == "__main__":
    watermark = get_watermark("coinbase", "BTC-USD")
    print("Current watermark:", watermark)