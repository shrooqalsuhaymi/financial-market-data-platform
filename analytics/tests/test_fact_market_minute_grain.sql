SELECT
    product_id,
    date_id,
    time_id,
    COUNT(*) AS record_count
FROM {{ ref('fact_market_minute') }}
GROUP BY
    product_id,
    date_id,
    time_id
HAVING COUNT(*) > 1