WITH minute_trades AS (
    SELECT
        product_id,
        trade_id,
        trade_time,
        price,
        size,

        DATE_TRUNC(
            'minute', trade_time AT TIME ZONE 'UTC'
        ) AS minute_start_utc

    FROM {{ source('silver', 'trades') }}
),

aggregated AS (
    SELECT
        product_id,
        minute_start_utc,

        COUNT(*) AS trade_count,
        SUM(size) AS trading_volume,
        SUM(price * size) AS quote_volume,

        (ARRAY_AGG(
            price ORDER BY trade_time, trade_id
        ))[1] AS open_price,

        MAX(price) AS high_price,
        MIN(price) AS low_price,

        (ARRAY_AGG(
            price ORDER BY trade_time DESC, trade_id DESC
        ))[1] AS close_price

    FROM minute_trades
    GROUP BY product_id, minute_start_utc
)

SELECT
    product_id,

    TO_CHAR(minute_start_utc, 'YYYYMMDD')::INTEGER AS date_id,

    EXTRACT(HOUR FROM minute_start_utc)::INTEGER * 60
        + EXTRACT(MINUTE FROM minute_start_utc)::INTEGER AS time_id,

    minute_start_utc,
    trade_count,
    trading_volume,
    quote_volume,
    open_price,
    high_price,
    low_price,
    close_price,

    quote_volume / NULLIF(trading_volume, 0) AS vwap

FROM aggregated