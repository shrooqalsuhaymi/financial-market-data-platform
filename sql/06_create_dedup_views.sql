CREATE OR REPLACE VIEW staging.v_trades_classified AS

WITH valid_trades AS (
    SELECT
        t.*,

        ROW_NUMBER() OVER (
            PARTITION BY batch_id, product_id, trade_id
            ORDER BY record_index
        ) AS row_num

    FROM staging.v_trades_validated AS t
    WHERE cardinality(rejection_reasons) = 0
),

trade_versions AS (
    SELECT
        batch_id,
        product_id,
        trade_id,

        COUNT(DISTINCT (
            price, size, side, trade_time
        )) AS version_count

    FROM valid_trades
    GROUP BY batch_id, product_id, trade_id
)

SELECT
    v.*,

    CASE
        WHEN s.trade_id IS NOT NULL
            AND (v.price, v.size, v.side, v.trade_time)
                IS NOT DISTINCT FROM
                (s.price, s.size, s.side, s.trade_time)
            THEN 'duplicate'

        WHEN s.trade_id IS NOT NULL
            THEN 'conflict'

        WHEN tv.version_count > 1
            THEN 'conflict'

        WHEN v.row_num = 1
            THEN 'new'

        ELSE 'duplicate'

    END AS dedup_status

FROM valid_trades AS v

JOIN trade_versions AS tv
    USING (batch_id, product_id, trade_id)

LEFT JOIN silver.trades AS s
    ON v.product_id = s.product_id
    AND v.trade_id = s.trade_id;