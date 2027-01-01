CREATE OR REPLACE VIEW staging.v_trades_typed AS

SELECT
    t.batch_id,
    t.record_index,
    t.payload,
    b.product_id,
    b.source_id,
    t.ingested_at,

    CASE
        WHEN pg_input_is_valid(t.payload->>'trade_id', 'bigint')
        THEN (t.payload->>'trade_id')::BIGINT
    END AS trade_id,

    CASE
        WHEN pg_input_is_valid(t.payload->>'price', 'numeric')
        THEN (t.payload->>'price')::NUMERIC
    END AS price,

    CASE
        WHEN pg_input_is_valid(t.payload->>'size', 'numeric')
        THEN (t.payload->>'size')::NUMERIC
    END AS size,

    t.payload->>'side' AS side,

    CASE
        WHEN (t.payload->>'time') ~
            '^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}([.][0-9]+)?(Z|[+-][0-9]{2}:[0-9]{2})$'

            AND pg_input_is_valid(
                t.payload->>'time', 'timestamp with time zone'
            )
        THEN (t.payload->>'time')::TIMESTAMPTZ
    END AS trade_time

FROM staging.trades AS t

JOIN staging.ingestion_batches AS b
    ON t.batch_id = b.batch_id;



CREATE OR REPLACE VIEW staging.v_trades_validated AS

SELECT
    t.*,

    ARRAY_REMOVE(
        ARRAY[
            CASE WHEN trade_id IS NULL OR trade_id <= 0
                THEN 'invalid_trade_id' END,

            CASE WHEN price IS NULL
                OR price <= 0
                OR price >= 'Infinity'::NUMERIC
                THEN 'invalid_price' END,

            CASE WHEN size IS NULL
                OR size <= 0
                OR size >= 'Infinity'::NUMERIC
                THEN 'invalid_size' END,

            CASE WHEN side IS NULL
                OR side NOT IN ('buy', 'sell')
                THEN 'invalid_side' END,

            CASE WHEN trade_time IS NULL
                OR NOT isfinite(trade_time)
                THEN 'invalid_trade_time' END,

            CASE WHEN ingested_at IS NULL
                OR NOT isfinite(ingested_at)
                THEN 'invalid_ingested_at' END
        ],
        NULL
    ) AS rejection_reasons

FROM staging.v_trades_typed AS t;