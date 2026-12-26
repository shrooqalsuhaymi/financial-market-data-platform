WITH silver_records AS (
    SELECT
        product_id,
        trade_id,
        trade_time,
        DATE_TRUNC('minute', trade_time AT TIME ZONE 'UTC') AS minute_start_utc,
        price,
        size
    FROM {{ source('silver', 'trades') }}
),

ranked AS (
    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY product_id, minute_start_utc
            ORDER BY trade_time, trade_id
        ) AS first_rank,
        ROW_NUMBER() OVER (
            PARTITION BY product_id, minute_start_utc
            ORDER BY trade_time DESC, trade_id DESC
        ) AS last_rank
    FROM silver_records
),

expected AS (
    SELECT
        product_id,
        minute_start_utc,
        COUNT(*) AS trade_count,
        SUM(size) AS trading_volume,
        SUM(price * size) AS quote_volume,
        MAX(price) FILTER (WHERE first_rank = 1) AS open_price,
        MAX(price) AS high_price,
        MIN(price) AS low_price,
        MAX(price) FILTER (WHERE last_rank = 1) AS close_price
    FROM ranked
    GROUP BY product_id, minute_start_utc
)

SELECT
    s.product_id AS silver_product,
    g.product_id AS gold_product,
    s.minute_start_utc AS silver_minute,
    g.minute_start_utc AS gold_minute
FROM expected AS s

FULL OUTER JOIN {{ ref('fact_market_minute') }} AS g
    ON s.product_id = g.product_id
    AND s.minute_start_utc = g.minute_start_utc

WHERE
    s.product_id IS NULL
    OR g.product_id IS NULL
    OR s.trade_count IS DISTINCT FROM g.trade_count
    OR s.trading_volume IS DISTINCT FROM g.trading_volume
    OR s.quote_volume IS DISTINCT FROM g.quote_volume
    OR s.open_price IS DISTINCT FROM g.open_price
    OR s.high_price IS DISTINCT FROM g.high_price
    OR s.low_price IS DISTINCT FROM g.low_price
    OR s.close_price IS DISTINCT FROM g.close_price
    OR (s.quote_volume / NULLIF(s.trading_volume, 0))
        IS DISTINCT FROM g.vwap