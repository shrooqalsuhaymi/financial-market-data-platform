BEGIN;

DO $$
BEGIN
    IF current_database() <> 'financial_market_ci' THEN
        RAISE EXCEPTION 'Expected isolated CI database';
    END IF;
END;
$$;

CREATE TEMP TABLE expected_fact (
    product_id TEXT NOT NULL,
    minute_start_utc TIMESTAMP NOT NULL,
    date_id INTEGER NOT NULL,
    time_id INTEGER NOT NULL,
    trade_count BIGINT NOT NULL,
    trading_volume NUMERIC NOT NULL,
    quote_volume NUMERIC NOT NULL,
    open_price NUMERIC NOT NULL,
    high_price NUMERIC NOT NULL,
    low_price NUMERIC NOT NULL,
    close_price NUMERIC NOT NULL,
    vwap NUMERIC NOT NULL,
    last_trade_loaded_at TIMESTAMPTZ NOT NULL,

    PRIMARY KEY (product_id, minute_start_utc)
) ON COMMIT DROP;


INSERT INTO expected_fact
VALUES
(
    'CI-BTC-USD',
    '2026-01-01 00:01:00',
    20260101,
    1,
    1,
    2,
    260,
    130,
    130,
    130,
    130,
    130,
    '2026-01-02T00:05:02Z'
),
(
    'CI-ETH-USD',
    '2026-01-01 00:00:00',
    20260101,
    0,
    1,
    4,
    200,
    50,
    50,
    50,
    50,
    50,
    '2026-01-02T00:05:03Z'
);


\if :late_arrival

INSERT INTO expected_fact
VALUES
(
    'CI-BTC-USD',
    '2026-01-01 00:00:00',
    20260101,
    0,
    3,
    4,
    380,
    80,
    120,
    80,
    120,
    95,
    '2026-01-02T00:06:00Z'
),
(
    'CI-BTC-USD',
    '2026-01-02 00:02:00',
    20260102,
    2,
    1,
    1,
    150,
    150,
    150,
    150,
    150,
    150,
    '2026-01-02T00:06:01Z'
);

\else

INSERT INTO expected_fact
VALUES
(
    'CI-BTC-USD',
    '2026-01-01 00:00:00',
    20260101,
    0,
    2,
    2,
    220,
    100,
    120,
    100,
    120,
    110,
    '2026-01-02T00:05:01Z'
);

\endif


DO $$
DECLARE
    expected_rows BIGINT;
    expected_trades BIGINT;
    expected_dates BIGINT;
BEGIN

    SELECT
        COUNT(*),
        SUM(trade_count),
        COUNT(DISTINCT date_id)
    INTO
        expected_rows,
        expected_trades,
        expected_dates
    FROM expected_fact;

    IF expected_rows = 0 THEN
        RAISE EXCEPTION 'FAIL: Empty expected dataset';
    END IF;


    IF (SELECT COUNT(*) FROM silver.trades)
        <> expected_trades
    THEN
        RAISE EXCEPTION 'FAIL: Unexpected Silver trade count';
    END IF;


    IF (SELECT COUNT(*) FROM gold.fact_market_minute)
        <> expected_rows
    THEN
        RAISE EXCEPTION 'FAIL: Unexpected Gold row count';
    END IF;


    IF EXISTS (
        SELECT 1

        FROM expected_fact AS e

        FULL OUTER JOIN gold.fact_market_minute AS g
            ON e.product_id = g.product_id
            AND e.minute_start_utc = g.minute_start_utc

        WHERE
            e.product_id IS NULL
            OR g.product_id IS NULL
            OR ROW(
                g.date_id,
                g.time_id,
                g.trade_count,
                g.trading_volume,
                g.quote_volume,
                g.open_price,
                g.high_price,
                g.low_price,
                g.close_price,
                g.vwap,
                g.last_trade_loaded_at
            ) IS DISTINCT FROM ROW(
                e.date_id,
                e.time_id,
                e.trade_count,
                e.trading_volume,
                e.quote_volume,
                e.open_price,
                e.high_price,
                e.low_price,
                e.close_price,
                e.vwap,
                e.last_trade_loaded_at
            )
    )
    THEN
        RAISE EXCEPTION 'FAIL: Gold metrics mismatch';
    END IF;


    IF (SELECT COUNT(*) FROM gold.dim_product) <> 2 THEN
        RAISE EXCEPTION 'FAIL: Product dimension mismatch';
    END IF;


    IF (SELECT COUNT(*) FROM gold.dim_date) <> expected_dates THEN
        RAISE EXCEPTION 'FAIL: Date dimension mismatch';
    END IF;


    IF (SELECT COUNT(*) FROM gold.dim_time) <> 1440 THEN
        RAISE EXCEPTION 'FAIL: Time dimension mismatch';
    END IF;


    RAISE NOTICE 'PASS: Silver trade count = %', expected_trades;
    RAISE NOTICE 'PASS: Gold row count = %', expected_rows;
    RAISE NOTICE 'PASS: OHLC, volume and VWAP';
    RAISE NOTICE 'PASS: Incremental load timestamps';
    RAISE NOTICE 'PASS: Dimension verification';

END;
$$;

ROLLBACK;