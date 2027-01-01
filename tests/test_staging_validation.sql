BEGIN;

INSERT INTO staging.ingestion_batches (
    batch_id, source_id, product_id, raw_file_key
)
VALUES (
    '00000000-0000-0000-0000-000000000003',
    'test',
    'TEST-USD',
    'test/validation.json'
);


WITH test_cases AS (
    SELECT *
    FROM (
        VALUES
            (0, '{}'::JSONB),
            (1, '{"price": "abc"}'::JSONB),
            (2, '{"size": "-1"}'::JSONB),
            (3, '{"side": "unknown"}'::JSONB),
            (4, '{"time": "2026-12-26T10:00:00"}'::JSONB),
            (5, '{"trade_id": 999999999999999999999}'::JSONB),
            (6, '{}'::JSONB),
            (7, '{"price": "NaN"}'::JSONB),
            (8, '{"price": "Infinity"}'::JSONB),
            (9, '{"trade_id": 0}'::JSONB),
            (10, '{"trade_id": -1}'::JSONB)
    ) AS cases(record_index, changes)
)

INSERT INTO staging.trades (
    batch_id, record_index, payload, ingested_at
)
SELECT
    '00000000-0000-0000-0000-000000000003'::UUID,
    record_index,

    '{
        "trade_id": 1,
        "price": "100.50",
        "size": "0.25",
        "side": "buy",
        "time": "2026-12-26T10:00:00Z"
    }'::JSONB || changes,

    CASE
        WHEN record_index = 6 THEN NULL
        ELSE '2026-12-26T10:00:01Z'::TIMESTAMPTZ
    END

FROM test_cases;


SELECT record_index, rejection_reasons
FROM staging.v_trades_validated
WHERE batch_id = '00000000-0000-0000-0000-000000000003'
ORDER BY record_index;


DO $$
BEGIN
    IF EXISTS (
        SELECT 1
        FROM (
            VALUES
                (0, ARRAY[]::TEXT[]),
                (1, ARRAY['invalid_price']),
                (2, ARRAY['invalid_size']),
                (3, ARRAY['invalid_side']),
                (4, ARRAY['invalid_trade_time']),
                (5, ARRAY['invalid_trade_id']),
                (6, ARRAY['invalid_ingested_at']),
                (7, ARRAY['invalid_price']),
                (8, ARRAY['invalid_price']),
                (9, ARRAY['invalid_trade_id']),
                (10, ARRAY['invalid_trade_id'])
        ) AS expected(record_index, reasons)

        LEFT JOIN staging.v_trades_validated AS actual
            ON actual.record_index = expected.record_index
            AND actual.batch_id =
                '00000000-0000-0000-0000-000000000003'

        WHERE actual.rejection_reasons
            IS DISTINCT FROM expected.reasons
    )
    THEN
        RAISE EXCEPTION 'FAIL: Validation results mismatch';
    END IF;

    RAISE NOTICE 'PASS: All validation tests passed';
END;
$$;

ROLLBACK;