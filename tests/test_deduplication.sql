BEGIN;

INSERT INTO silver.products
VALUES ('TEST-USD', 'TEST', 'USD', 0.00000001, 0.01);

INSERT INTO silver.ingestion_batches
VALUES (
    '00000000-0000-0000-0000-000000000005',
    'test',
    'test/existing.json'
);

INSERT INTO silver.trades
VALUES (
    3, 'TEST-USD', 100.50, 0.25, 'buy',
    '2026-12-26T10:00:00Z',
    '2026-12-26T10:00:01Z',
    '2026-12-26T10:01:00Z',
    '00000000-0000-0000-0000-000000000005'
);


INSERT INTO staging.ingestion_batches
    (batch_id, source_id, product_id, raw_file_key)
VALUES (
    '00000000-0000-0000-0000-000000000004',
    'test',
    'TEST-USD',
    'test/dedup.json'
);


INSERT INTO staging.trades (
    batch_id, record_index, payload, ingested_at
)

SELECT
    '00000000-0000-0000-0000-000000000004'::UUID,
    record_index,

    jsonb_build_object(
        'trade_id', trade_id,
        'price', price,
        'size', '0.25',
        'side', 'buy',
        'time', '2026-12-26T10:00:00Z'
    ),

    '2026-12-26T10:00:01Z'::TIMESTAMPTZ

FROM (
    VALUES
        (0, 1, '100.50'),
        (1, 1, '100.50'),
        (2, 2, '100.50'),
        (3, 2, '200.50'),
        (4, 3, '100.50'),
        (5, 3, '300.50'),
        (6, 4, '100.50')
) AS cases(record_index, trade_id, price);


SELECT record_index, trade_id, price, dedup_status
FROM staging.v_trades_classified
WHERE batch_id = '00000000-0000-0000-0000-000000000004'
ORDER BY record_index;


DO $$
BEGIN
    IF EXISTS (
        SELECT 1
        FROM (
            VALUES
                (0, 'new'),
                (1, 'duplicate'),
                (2, 'conflict'),
                (3, 'conflict'),
                (4, 'duplicate'),
                (5, 'conflict'),
                (6, 'new')
        ) AS expected(record_index, status)

        LEFT JOIN staging.v_trades_classified AS actual
            ON actual.record_index = expected.record_index
            AND actual.batch_id =
                '00000000-0000-0000-0000-000000000004'

        WHERE actual.dedup_status
            IS DISTINCT FROM expected.status
    )
    THEN
        RAISE EXCEPTION 'FAIL: Deduplication results mismatch';
    END IF;

    RAISE NOTICE 'PASS: All deduplication tests passed';
END;
$$;

ROLLBACK;