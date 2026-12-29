{{ config(materialized='view') }}

WITH hourly AS (
    SELECT
        product_id,

        DATE_TRUNC(
            'hour', minute_start_utc
        ) AS hour_start_utc,

        COUNT(*) AS observed_minutes,

        SUM(trade_count) AS trade_count,
        SUM(trading_volume) AS trading_volume,
        SUM(quote_volume) AS quote_volume,

        (ARRAY_AGG(
            open_price ORDER BY minute_start_utc
        ))[1] AS open_price,

        MAX(high_price) AS high_price,
        MIN(low_price) AS low_price,

        (ARRAY_AGG(
            close_price ORDER BY minute_start_utc DESC
        ))[1] AS close_price,

        COUNT(log_return) AS return_observation_count,

        STDDEV_SAMP(log_return) * 100 AS volatility_pct

    FROM {{ ref('market_minute_metrics') }}

    GROUP BY
        product_id,
        DATE_TRUNC('hour', minute_start_utc)
)

SELECT
    product_id,

    TO_CHAR(hour_start_utc, 'YYYYMMDD')::INTEGER AS date_id,

    EXTRACT(HOUR FROM hour_start_utc)::INTEGER * 60 AS time_id,

    hour_start_utc,

    observed_minutes,
    60 AS expected_minutes,

    ROUND(observed_minutes * 100.0 / 60, 2)
        AS coverage_pct,

    observed_minutes = 60 AS has_all_minute_buckets,

    trade_count,
    trading_volume,
    quote_volume,

    open_price,
    high_price,
    low_price,
    close_price,

    quote_volume / NULLIF(trading_volume, 0) AS vwap,

    (
        close_price / NULLIF(open_price, 0) - 1
    ) * 100 AS observed_price_change_pct,

    trade_count::NUMERIC / NULLIF(observed_minutes, 0)
        AS average_trades_per_minute,

    return_observation_count,
    volatility_pct

FROM hourly