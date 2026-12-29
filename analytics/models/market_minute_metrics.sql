{{ config(materialized='view') }}

WITH minute_history AS (
    SELECT
        m.*,

        LAG(minute_start_utc) OVER (
            PARTITION BY product_id
            ORDER BY minute_start_utc
        ) AS previous_minute_start_utc,

        LAG(close_price) OVER (
            PARTITION BY product_id
            ORDER BY minute_start_utc
        ) AS previous_close_price

    FROM {{ ref('fact_market_minute') }} AS m
)

SELECT
    *,

    CASE
        WHEN previous_minute_start_utc =
            minute_start_utc - INTERVAL '1 minute'
            AND previous_close_price > 0
            AND close_price > 0
        THEN (
            close_price / previous_close_price - 1
        ) * 100
    END AS close_to_close_return_pct,

    CASE
        WHEN previous_minute_start_utc =
            minute_start_utc - INTERVAL '1 minute'
            AND previous_close_price > 0
            AND close_price > 0
        THEN LN(close_price / previous_close_price)
    END AS log_return,

    (high_price - low_price)
        / NULLIF(open_price, 0) * 100
        AS price_range_pct,

    trading_volume / NULLIF(trade_count, 0)
        AS average_trade_size,

    quote_volume / NULLIF(trade_count, 0)
        AS average_trade_notional

FROM minute_history