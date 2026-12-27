CREATE OR REPLACE VIEW streaming.v_trades_typed AS

SELECT
    topic,
    partition_id,
    kafka_offset,
    product_id,
    received_at,
    stored_at,

    CASE
        WHEN pg_input_is_valid(payload->>'trade_id', 'bigint')
        THEN (payload->>'trade_id')::BIGINT
    END AS trade_id,

    CASE
        WHEN pg_input_is_valid(payload->>'price', 'numeric')
        THEN (payload->>'price')::NUMERIC
    END AS price,

    CASE
        WHEN pg_input_is_valid(payload->>'size', 'numeric')
        THEN (payload->>'size')::NUMERIC
    END AS size,

    payload->>'side' AS side,

    CASE
        WHEN pg_input_is_valid(
            payload->>'time', 'timestamp with time zone'
        )
        THEN (payload->>'time')::TIMESTAMPTZ
    END AS trade_time

FROM streaming.market_events

WHERE event_type = 'match'
  AND source_id = 'coinbase';


CREATE OR REPLACE VIEW streaming.v_live_trades AS

WITH valid AS (
    SELECT *

    FROM streaming.v_trades_typed

    WHERE trade_id > 0
      AND price > 0
      AND price < 'Infinity'::NUMERIC
      AND size > 0
      AND size < 'Infinity'::NUMERIC
      AND side IN ('buy', 'sell')
      AND trade_time IS NOT NULL
      AND isfinite(trade_time)
),

stats AS (
    SELECT
        product_id,
        trade_id,
        COUNT(*) AS event_count,

        COUNT(DISTINCT (
            price, size, side, trade_time
        )) AS variant_count

    FROM valid

    GROUP BY product_id, trade_id
),

first_seen AS (
    SELECT DISTINCT ON (product_id, trade_id)
        *

    FROM valid

    ORDER BY
        product_id,
        trade_id,
        received_at,
        topic,
        partition_id,
        kafka_offset
)

SELECT
    f.*,

    f.price * f.size AS quote_volume,

    EXTRACT(
        EPOCH FROM (f.received_at - f.trade_time)
    ) * 1000 AS arrival_delay_ms,

    s.event_count,

    s.variant_count > 1 AS has_conflict

FROM first_seen AS f

JOIN stats AS s
    USING (product_id, trade_id);