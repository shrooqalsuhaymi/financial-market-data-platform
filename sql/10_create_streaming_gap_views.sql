CREATE OR REPLACE VIEW streaming.v_trade_gaps AS

WITH typed AS (
    SELECT
        product_id,

        CASE
            WHEN pg_input_is_valid(
                payload->>'trade_id', 'bigint'
            )
            THEN (payload->>'trade_id')::BIGINT
        END AS trade_id

    FROM streaming.market_events

    WHERE event_type = 'match'
      AND source_id = 'coinbase'
),

observed AS (
    SELECT DISTINCT
        product_id,
        trade_id

    FROM typed

    WHERE trade_id > 0
),

ordered AS (
    SELECT
        product_id,
        trade_id,

        LEAD(trade_id) OVER (
            PARTITION BY product_id
            ORDER BY trade_id
        ) AS next_id

    FROM observed
)

SELECT
    product_id,
    trade_id + 1 AS gap_start,
    next_id - 1 AS gap_end,
    next_id - trade_id - 1 AS gap_size

FROM ordered

WHERE next_id - trade_id > 1;


CREATE OR REPLACE VIEW streaming.v_gap_reconciliation AS

SELECT
    g.product_id,
    g.gap_start,
    g.gap_end,
    g.gap_size,

    r.rest_trades,

    g.gap_size - r.rest_trades AS uncovered_ids,

    CASE
        WHEN r.rest_trades = g.gap_size
            THEN 'covered_by_rest'

        WHEN r.rest_trades > 0
            THEN 'partially_covered'

        ELSE 'not_covered'
    END AS recovery_status

FROM streaming.v_trade_gaps AS g

CROSS JOIN LATERAL (
    SELECT COUNT(*) AS rest_trades

    FROM silver.trades AS s

    WHERE s.product_id = g.product_id
      AND s.trade_id BETWEEN g.gap_start AND g.gap_end

) AS r;