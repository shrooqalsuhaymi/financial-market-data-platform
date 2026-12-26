WITH batch_input AS MATERIALIZED (
    SELECT
        v.*,
        b.raw_file_key
    FROM staging.v_trades_validated AS v
    JOIN staging.ingestion_batches AS b
        ON v.batch_id = b.batch_id
    WHERE v.batch_id = %s
),

ranked_valid AS MATERIALIZED (
    SELECT
        t.*,

        ROW_NUMBER() OVER (
            PARTITION BY product_id, trade_id
            ORDER BY record_index
        ) AS row_num,

        (
            MIN(price) OVER w <> MAX(price) OVER w
            OR MIN(size) OVER w <> MAX(size) OVER w
            OR MIN(side) OVER w <> MAX(side) OVER w
            OR MIN(trade_time) OVER w <> MAX(trade_time) OVER w
        ) AS has_conflict

    FROM batch_input AS t
    WHERE cardinality(rejection_reasons) = 0

    WINDOW w AS (
        PARTITION BY product_id, trade_id
    )
),

batch_rows AS MATERIALIZED (
    SELECT
        v.batch_id,
        v.record_index,
        v.payload,
        v.product_id,
        v.source_id,
        v.ingested_at,
        v.trade_id,
        v.price,
        v.size,
        v.side,
        v.trade_time,
        v.rejection_reasons,
        v.raw_file_key,

        CASE
            WHEN s.trade_id IS NOT NULL
                AND (v.price, v.size, v.side, v.trade_time)
                    IS NOT DISTINCT FROM
                    (s.price, s.size, s.side, s.trade_time)
                THEN 'duplicate'

            WHEN s.trade_id IS NOT NULL
                THEN 'conflict'

            WHEN v.has_conflict
                THEN 'conflict'

            WHEN v.row_num = 1
                THEN 'new'

            ELSE 'duplicate'
        END AS processing_status

    FROM ranked_valid AS v

    LEFT JOIN silver.trades AS s
        ON v.product_id = s.product_id
        AND v.trade_id = s.trade_id

    UNION ALL

    SELECT
        t.*,
        'invalid' AS processing_status
    FROM batch_input AS t
    WHERE cardinality(rejection_reasons) > 0
),

quarantined AS (
    INSERT INTO staging.rejected_trades (
        batch_id, record_index, product_id, source_id,
        raw_file_key, payload, ingested_at, rejection_reasons
    )
    SELECT
        batch_id, record_index, product_id, source_id,
        raw_file_key, payload, ingested_at,

        CASE
            WHEN processing_status = 'conflict'
                THEN ARRAY['conflicting_trade']
            ELSE rejection_reasons
        END

    FROM batch_rows
    WHERE processing_status IN ('invalid', 'conflict')

    ON CONFLICT (batch_id, record_index) DO NOTHING
    RETURNING 1
),

loaded AS (
    INSERT INTO silver.trades (
        trade_id, product_id, price, size, side,
        trade_time, ingested_at, loaded_at, batch_id
    )
    SELECT
        trade_id, product_id, price, size, side,
        trade_time, ingested_at, CURRENT_TIMESTAMP, batch_id

    FROM batch_rows
    WHERE processing_status = 'new'

    ON CONFLICT (product_id, trade_id) DO NOTHING
    RETURNING 1
)

SELECT
    COUNT(*) AS total_records,

    COUNT(*) FILTER (
        WHERE processing_status = 'new'
    ) AS new_records,

    COUNT(*) FILTER (
        WHERE processing_status = 'duplicate'
    ) AS duplicate_records,

    COUNT(*) FILTER (
        WHERE processing_status = 'invalid'
    ) AS invalid_records,

    COUNT(*) FILTER (
        WHERE processing_status = 'conflict'
    ) AS conflict_records,

    (SELECT COUNT(*) FROM loaded) AS inserted_records,
    (SELECT COUNT(*) FROM quarantined) AS quarantined_records

FROM batch_rows;