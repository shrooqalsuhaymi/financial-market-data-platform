SELECT *
FROM {{ ref('fact_market_minute') }}
WHERE
    trade_count IS NULL
    OR trading_volume IS NULL
    OR quote_volume IS NULL
    OR open_price IS NULL
    OR close_price IS NULL
    OR high_price IS NULL
    OR low_price IS NULL
    OR vwap IS NULL
    OR trade_count <= 0
    OR trading_volume <= 0
    OR quote_volume <= 0
    OR low_price <= 0
    OR high_price < GREATEST(open_price, close_price, low_price)
    OR low_price > LEAST(open_price, close_price, high_price)
    OR vwap NOT BETWEEN low_price AND high_price