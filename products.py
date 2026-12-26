import requests
from decimal import Decimal
from database import get_connection


def fetch_product(product_id):
    url = f"https://api.exchange.coinbase.com/products/{product_id}"

    response = requests.get(url, timeout=10)
    response.raise_for_status()

    product = response.json()

    if product["id"] != product_id:
        raise ValueError("Product ID mismatch")

    return product


def sync_product(product_id):
    product = fetch_product(product_id)

    with get_connection() as conn:
        with conn.cursor() as cursor:

            cursor.execute(
                """
                INSERT INTO silver.products (
                    product_id,
                    base_currency,
                    quote_currency,
                    base_increment,
                    quote_increment
                )
                VALUES (%s, %s, %s, %s, %s)

                ON CONFLICT (product_id) DO UPDATE SET
                    base_currency = EXCLUDED.base_currency,
                    quote_currency = EXCLUDED.quote_currency,
                    base_increment = EXCLUDED.base_increment,
                    quote_increment = EXCLUDED.quote_increment
                """,
                (
                    product["id"],
                    product["base_currency"],
                    product["quote_currency"],
                    Decimal(product["base_increment"]),
                    Decimal(product["quote_increment"])
                )
            )

    return product_id


if __name__ == "__main__":
    print("Product synchronized:", sync_product("BTC-USD"))