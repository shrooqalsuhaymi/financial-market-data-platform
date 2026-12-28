BEGIN;

DO $$
BEGIN
    IF current_database() <> 'financial_market_ci' THEN
        RAISE EXCEPTION 'Refusing to seed a non-test database';
    END IF;
END;
$$;

INSERT INTO silver.products (
    product_id,
    base_currency,
    quote_currency,
    base_increment,
    quote_increment
)
VALUES
    ('CI-BTC-USD', 'BTC', 'USD', 0.00000001, 0.01),
    ('CI-ETH-USD', 'ETH', 'USD', 0.00000001, 0.01);

INSERT INTO silver.ingestion_batches (
    batch_id,
    source_id,
    raw_file_key
)
VALUES (
    '00000000-0000-0000-0000-000000000101',
    'test',
    'test/dbt/initial.json'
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
    1,
    'CI-BTC-USD',
    100,
    1,
    'buy',
    '2026-01-01T00:00:20Z',
    '2026-01-02T00:05:00Z',
    '2026-01-02T00:05:01Z',
    '00000000-0000-0000-0000-000000000101'
),
(
    2,
    'CI-BTC-USD',
    120,
    1,
    'sell',
    '2026-01-01T00:00:20Z',
    '2026-01-02T00:05:00Z',
    '2026-01-02T00:05:01Z',
    '00000000-0000-0000-0000-000000000101'
),
(
    3,
    'CI-BTC-USD',
    130,
    2,
    'buy',
    '2026-01-01T00:01:15Z',
    '2026-01-02T00:05:00Z',
    '2026-01-02T00:05:02Z',
    '00000000-0000-0000-0000-000000000101'
),
(
    1,
    'CI-ETH-USD',
    50,
    4,
    'sell',
    '2026-01-01T00:00:30Z',
    '2026-01-02T00:05:00Z',
    '2026-01-02T00:05:03Z',
    '00000000-0000-0000-0000-000000000101'
);

COMMIT;