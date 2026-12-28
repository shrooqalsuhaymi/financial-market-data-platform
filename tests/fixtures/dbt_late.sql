BEGIN;

DO $$
BEGIN
    IF current_database() <> 'financial_market_ci' THEN
        RAISE EXCEPTION 'Refusing to seed a non-test database';
    END IF;
END;
$$;

INSERT INTO silver.ingestion_batches (
    batch_id,
    source_id,
    raw_file_key
)
VALUES (
    '00000000-0000-0000-0000-000000000102',
    'test',
    'test/dbt/late.json'
);

INSERT INTO silver.trades (
    trade_id,
    product_id,
    price,
    size,
    side,
    trade_time,
    ingested_at,
    loaded_at,
    batch_id
)
VALUES
(
    4,
    'CI-BTC-USD',
    80,
    2,
    'sell',
    '2026-01-01T00:00:10Z',
    '2026-01-02T00:05:59Z',
    '2026-01-02T00:06:00Z',
    '00000000-0000-0000-0000-000000000102'
),
(
    5,
    'CI-BTC-USD',
    150,
    1,
    'buy',
    '2026-01-02T00:02:05Z',
    '2026-01-02T00:05:59Z',
    '2026-01-02T00:06:01Z',
    '00000000-0000-0000-0000-000000000102'
);

COMMIT;