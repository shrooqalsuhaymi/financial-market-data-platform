BEGIN;

INSERT INTO silver.products (
    product_id,
    base_currency,
    quote_currency,
    base_increment,
    quote_increment
)
VALUES (
    'TEST-USD',
    'TEST',
    'USD',
    0.00000001,
    0.01
);

INSERT INTO silver.ingestion_batches (
    batch_id,
    source_id,
    raw_file_key
)
VALUES (
    '00000000-0000-0000-0000-000000000001',
    'test',
    'test/sample.json'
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
VALUES (
    1,
    'TEST-USD',
    100.50,
    0.25,
    'buy',
    '2026-12-26T10:00:00Z',
    '2026-12-26T10:00:01Z',
    '2026-12-26T10:01:00Z',
    '00000000-0000-0000-0000-000000000001'
);



DO $$
BEGIN
    UPDATE silver.trades
    SET price = -100
    WHERE product_id = 'TEST-USD' AND trade_id = 1;

    RAISE EXCEPTION 'FAIL: Negative price was accepted';

EXCEPTION
    WHEN check_violation THEN
        RAISE NOTICE 'PASS: Negative price was rejected';
END;
$$;


DO $$
BEGIN
    INSERT INTO silver.trades
    SELECT *
    FROM silver.trades
    WHERE product_id = 'TEST-USD' AND trade_id = 1;

    RAISE EXCEPTION 'FAIL: Duplicate trade was accepted';

EXCEPTION
    WHEN unique_violation THEN
        RAISE NOTICE 'PASS: Duplicate trade was rejected';
END;
$$;

DO $$
DECLARE
    invalid_id BIGINT;
BEGIN
    FOREACH invalid_id IN ARRAY ARRAY[0, -1]
    LOOP
        BEGIN
            UPDATE silver.trades
            SET trade_id = invalid_id
            WHERE product_id = 'TEST-USD'
              AND trade_id = 1;

            RAISE EXCEPTION 'FAIL: Invalid trade ID accepted';

        EXCEPTION
            WHEN check_violation THEN
                RAISE NOTICE 'PASS: Trade ID % rejected', invalid_id;
        END;
    END LOOP;
END;
$$;



-- Test invalid product
DO $$
BEGIN
    UPDATE silver.trades
    SET product_id = 'UNKNOWN-USD'
    WHERE product_id = 'TEST-USD' AND trade_id = 1;

    RAISE EXCEPTION 'FAIL: Unknown product was accepted';
EXCEPTION
    WHEN foreign_key_violation THEN
        RAISE NOTICE 'PASS: Unknown product was rejected';
END;
$$;

-- Test invalid batch
DO $$
BEGIN
    UPDATE silver.trades
    SET batch_id = '00000000-0000-0000-0000-000000000002'
    WHERE product_id = 'TEST-USD' AND trade_id = 1;

    RAISE EXCEPTION 'FAIL: Unknown batch was accepted';
EXCEPTION
    WHEN foreign_key_violation THEN
        RAISE NOTICE 'PASS: Unknown batch was rejected';
END;
$$;

-- Test missing value
DO $$
BEGIN
    UPDATE silver.trades
    SET price = NULL
    WHERE product_id = 'TEST-USD' AND trade_id = 1;

    RAISE EXCEPTION 'FAIL: NULL price was accepted';
EXCEPTION
    WHEN not_null_violation THEN
        RAISE NOTICE 'PASS: NULL price was rejected';
END;
$$;


INSERT INTO silver.products (
    product_id, base_currency, quote_currency,
    base_increment, quote_increment
)
VALUES (
    'TEST2-USD', 'TEST2', 'USD', 0.00000001, 0.01
);

INSERT INTO silver.trades (
    trade_id, product_id, price, size, side,
    trade_time, ingested_at, loaded_at, batch_id
)
SELECT
    trade_id, 'TEST2-USD', price, size, side,
    trade_time, ingested_at, loaded_at, batch_id
FROM silver.trades
WHERE product_id = 'TEST-USD' AND trade_id = 1;


DO $$
DECLARE
    invalid_price NUMERIC;
BEGIN
    FOREACH invalid_price IN ARRAY
        ARRAY['NaN'::NUMERIC, 'Infinity'::NUMERIC]
    LOOP
        BEGIN
            UPDATE silver.trades
            SET price = invalid_price
            WHERE product_id = 'TEST-USD' AND trade_id = 1;

            RAISE EXCEPTION 'FAIL: % was accepted', invalid_price;

        EXCEPTION
            WHEN check_violation THEN
                RAISE NOTICE 'PASS: % was rejected', invalid_price;
        END;
    END LOOP;
END;
$$;

ROLLBACK;