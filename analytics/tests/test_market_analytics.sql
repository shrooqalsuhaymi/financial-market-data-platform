WITH minute_expected AS (
    SELECT
        m.*,

        CASE
            WHEN p.close_price > 0 AND m.close_price > 0
            THEN (m.close_price / p.close_price - 1) * 100
        END AS expected_return_pct,

        CASE
            WHEN p.close_price > 0 AND m.close_price > 0
            THEN LN(m.close_price / p.close_price)
        END AS expected_log_return,

        (m.high_price - m.low_price)
            / NULLIF(m.open_price, 0) * 100
            AS expected_range_pct,

        m.trading_volume / NULLIF(m.trade_count, 0)
            AS expected_trade_size,

        m.quote_volume / NULLIF(m.trade_count, 0)
            AS expected_trade_notional

    FROM {{ ref('fact_market_minute') }} AS m

    LEFT JOIN {{ ref('fact_market_minute') }} AS p
        ON p.product_id = m.product_id
        AND p.minute_start_utc =
            m.minute_start_utc - INTERVAL '1 minute'
),

minute_errors AS (
    SELECT
        'minute_metrics_mismatch' AS check_name,
        COALESCE(e.product_id, a.product_id) AS product_id,
        COALESCE(
            e.minute_start_utc,
            a.minute_start_utc
        ) AS bucket_start_utc

    FROM minute_expected AS e

    FULL OUTER JOIN {{ ref('market_minute_metrics') }} AS a
        ON a.product_id = e.product_id
        AND a.minute_start_utc = e.minute_start_utc

    WHERE e.product_id IS NULL
        OR a.product_id IS NULL
        OR a.close_to_close_return_pct
            IS DISTINCT FROM e.expected_return_pct
        OR a.log_return
            IS DISTINCT FROM e.expected_log_return
        OR a.price_range_pct
            IS DISTINCT FROM e.expected_range_pct
        OR a.average_trade_size
            IS DISTINCT FROM e.expected_trade_size
        OR a.average_trade_notional
            IS DISTINCT FROM e.expected_trade_notional
),

period_expected AS (
    SELECT
        m.product_id,
        p.period_type,
        DATE_TRUNC(
            p.period_type,
            m.minute_start_utc
        ) AS bucket_start_utc,

        p.expected_minutes,
        COUNT(*) AS observed_minutes,
        SUM(m.trade_count) AS trade_count,
        SUM(m.trading_volume) AS trading_volume,
        SUM(m.quote_volume) AS quote_volume,

        (ARRAY_AGG(
            m.open_price ORDER BY m.minute_start_utc
        ))[1] AS open_price,

        MAX(m.high_price) AS high_price,
        MIN(m.low_price) AS low_price,

        (ARRAY_AGG(
            m.close_price ORDER BY m.minute_start_utc DESC
        ))[1] AS close_price,

        COUNT(m.expected_log_return)
            AS return_observation_count,

        STDDEV_SAMP(m.expected_log_return) * 100
            AS volatility_pct

    FROM minute_expected AS m

    CROSS JOIN (
        VALUES
            ('hour', 60),
            ('day', 1440)
    ) AS p(period_type, expected_minutes)

    GROUP BY
        m.product_id,
        p.period_type,
        p.expected_minutes,
        DATE_TRUNC(p.period_type, m.minute_start_utc)
),

period_actual AS (
    SELECT
        'hour' AS period_type,
        product_id,
        hour_start_utc AS bucket_start_utc,
        date_id,
        time_id,
        expected_minutes,
        observed_minutes,
        coverage_pct,
        has_all_minute_buckets,
        trade_count,
        trading_volume,
        quote_volume,
        open_price,
        high_price,
        low_price,
        close_price,
        vwap,
        observed_price_change_pct,
        average_trades_per_minute,
        return_observation_count,
        volatility_pct

    FROM {{ ref('fact_market_hour') }}

    UNION ALL

    SELECT
        'day' AS period_type,
        product_id,
        day_start_utc AS bucket_start_utc,
        date_id,
        NULL::INTEGER AS time_id,
        expected_minutes,
        observed_minutes,
        coverage_pct,
        has_all_minute_buckets,
        trade_count,
        trading_volume,
        quote_volume,
        open_price,
        high_price,
        low_price,
        close_price,
        vwap,
        observed_price_change_pct,
        average_trades_per_minute,
        return_observation_count,
        volatility_pct

    FROM {{ ref('fact_market_day') }}
),

period_errors AS (
    SELECT
        'aggregation_mismatch_' ||
            COALESCE(e.period_type, a.period_type) AS check_name,

        COALESCE(e.product_id, a.product_id) AS product_id,

        COALESCE(
            e.bucket_start_utc,
            a.bucket_start_utc
        ) AS bucket_start_utc

    FROM period_expected AS e

    FULL OUTER JOIN period_actual AS a
        ON a.product_id = e.product_id
        AND a.period_type = e.period_type
        AND a.bucket_start_utc = e.bucket_start_utc

    WHERE e.product_id IS NULL
        OR a.product_id IS NULL

        OR a.expected_minutes
            IS DISTINCT FROM e.expected_minutes

        OR a.observed_minutes
            IS DISTINCT FROM e.observed_minutes

        OR a.observed_minutes > a.expected_minutes

        OR a.coverage_pct IS DISTINCT FROM
            ROUND(
                e.observed_minutes * 100.0
                    / e.expected_minutes,
                2
            )

        OR a.has_all_minute_buckets IS DISTINCT FROM
            (e.observed_minutes = e.expected_minutes)

        OR a.trade_count IS DISTINCT FROM e.trade_count
        OR a.trading_volume IS DISTINCT FROM e.trading_volume
        OR a.quote_volume IS DISTINCT FROM e.quote_volume

        OR a.open_price IS DISTINCT FROM e.open_price
        OR a.high_price IS DISTINCT FROM e.high_price
        OR a.low_price IS DISTINCT FROM e.low_price
        OR a.close_price IS DISTINCT FROM e.close_price

        OR a.vwap IS DISTINCT FROM
            e.quote_volume / NULLIF(e.trading_volume, 0)

        OR a.observed_price_change_pct IS DISTINCT FROM
            (e.close_price / NULLIF(e.open_price, 0) - 1) * 100

        OR a.average_trades_per_minute IS DISTINCT FROM
            e.trade_count::NUMERIC / NULLIF(e.observed_minutes, 0)

        OR a.return_observation_count
            IS DISTINCT FROM e.return_observation_count

        OR (a.volatility_pct IS NULL)
            <> (e.volatility_pct IS NULL)

        OR ABS(a.volatility_pct - e.volatility_pct) > 0.000000001

        OR a.date_id IS DISTINCT FROM
            TO_CHAR(e.bucket_start_utc, 'YYYYMMDD')::INTEGER

        OR (
            e.period_type = 'hour'
            AND a.time_id IS DISTINCT FROM
                EXTRACT(HOUR FROM e.bucket_start_utc)::INTEGER * 60
        )
),

minute_duplicates AS (
    SELECT
        'duplicate_minute_metrics' AS check_name,
        product_id,
        minute_start_utc AS bucket_start_utc

    FROM {{ ref('market_minute_metrics') }}

    GROUP BY product_id, minute_start_utc

    HAVING COUNT(*) > 1
),

period_duplicates AS (
    SELECT
        'duplicate_' || period_type AS check_name,
        product_id,
        bucket_start_utc

    FROM period_actual

    GROUP BY
        period_type,
        product_id,
        bucket_start_utc

    HAVING COUNT(*) > 1
)

SELECT * FROM minute_errors

UNION ALL

SELECT * FROM period_errors

UNION ALL

SELECT * FROM minute_duplicates

UNION ALL

SELECT * FROM period_duplicates