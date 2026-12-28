WITH bounds AS (
    SELECT
        source_id,
        product_id,
        GREATEST(
            baseline_trade_id,
            last_completed_trade_id - 9999
        ) AS start_id,
        last_completed_trade_id AS end_id

    FROM control.pipeline_state

    WHERE source_id = 'coinbase'
      AND product_id = 'BTC-USD'
),

recent_trades AS (
    SELECT
        b.end_id - b.start_id + 1 AS expected_ids,

        (
            SELECT COUNT(*)
            FROM silver.trades AS t
            WHERE t.product_id = b.product_id
              AND t.trade_id BETWEEN b.start_id AND b.end_id
        ) AS observed_ids

    FROM bounds AS b
),

quarantine AS (
    SELECT
        COUNT(rejected_at) AS total_records,

        COUNT(rejected_at) FILTER (
            WHERE rejected_at >=
                CURRENT_TIMESTAMP - INTERVAL '24 hours'
        ) AS records_24h

    FROM staging.rejected_trades

    WHERE source_id = 'coinbase'
      AND product_id = 'BTC-USD'
)

SELECT
    r.expected_ids AS quality_recent_expected_ids,

    r.expected_ids - r.observed_ids
        AS quality_recent_missing_ids,

    q.total_records
        AS quality_quarantined_records,

    q.records_24h
        AS quality_quarantined_records_24h,

    pg_database_size(current_database())
        AS storage_database_bytes,

    pg_total_relation_size('silver.trades'::regclass)
        AS storage_silver_trades_bytes,

    pg_total_relation_size('gold.fact_market_minute'::regclass)
        AS storage_gold_fact_bytes,

    pg_total_relation_size(
        (
            SELECT c.oid
            FROM pg_catalog.pg_class AS c
            JOIN pg_catalog.pg_namespace AS n
                ON c.relnamespace = n.oid
            WHERE n.nspname = 'streaming'
              AND c.relname = 'market_events'
        )
    ) AS storage_streaming_events_bytes

FROM recent_trades AS r
CROSS JOIN quarantine AS q;