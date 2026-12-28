SELECT
    CURRENT_TIMESTAMP AS observed_at,

    p.source_id,
    p.product_id,

    p.last_completed_trade_id AS watermark,
    p.updated_at AS checkpoint_updated_at,

    checkpoint.trade_time AS checkpoint_trade_time,

    latest.trade_id AS latest_saved_trade_id,
    latest.trade_time AS latest_saved_trade_time,

    latest.trade_id - p.last_completed_trade_id
        AS saved_ahead_of_checkpoint_id_span,

    checkpoint.trade_id IS NULL
        AS checkpoint_trade_missing,

    g.latest_minute_at AS gold_latest_minute,
    g.latest_silver_load_at AS gold_latest_silver_load,

    ROUND(
        EXTRACT(EPOCH FROM (
            CURRENT_TIMESTAMP - p.updated_at
        )) / 60, 2
    ) AS checkpoint_age_minutes,

    ROUND(
        EXTRACT(EPOCH FROM (
            CURRENT_TIMESTAMP - checkpoint.trade_time
        )) / 60, 2
    ) AS watermark_trade_age_minutes,

    ROUND(
        EXTRACT(EPOCH FROM (
            CURRENT_TIMESTAMP - latest.trade_time
        )) / 60, 2
    ) AS silver_age_minutes,

    ROUND(
        EXTRACT(EPOCH FROM (
            CURRENT_TIMESTAMP - g.latest_minute_at
        )) / 60, 2
    ) AS gold_age_minutes

FROM control.pipeline_state AS p

LEFT JOIN silver.trades AS checkpoint
    ON checkpoint.product_id = p.product_id
    AND checkpoint.trade_id = p.last_completed_trade_id

LEFT JOIN LATERAL (
    SELECT
        t.trade_id,
        t.trade_time

    FROM silver.trades AS t

    WHERE t.product_id = p.product_id

    ORDER BY t.trade_id DESC

    LIMIT 1

) AS latest ON TRUE

LEFT JOIN LATERAL (
    SELECT
        MAX(f.minute_start_utc) AT TIME ZONE 'UTC'
            AS latest_minute_at,

        MAX(f.last_trade_loaded_at)
            AS latest_silver_load_at

    FROM gold.fact_market_minute AS f

    WHERE f.product_id = p.product_id

) AS g ON TRUE

WHERE p.source_id = 'coinbase'
    AND p.product_id = 'BTC-USD';