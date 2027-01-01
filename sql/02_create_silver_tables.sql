CREATE TABLE IF NOT EXISTS silver.products (
    product_id       TEXT     PRIMARY KEY,
    base_currency    TEXT     NOT NULL,
    quote_currency   TEXT     NOT NULL,
    base_increment   NUMERIC  NOT NULL CHECK (base_increment > 0 AND base_increment < 'Infinity'::NUMERIC),
    quote_increment  NUMERIC  NOT NULL CHECK (quote_increment > 0 AND quote_increment < 'Infinity'::NUMERIC)
);

CREATE TABLE IF NOT EXISTS silver.ingestion_batches (
    batch_id      UUID  PRIMARY KEY,
    source_id     TEXT  NOT NULL,
    raw_file_key  TEXT  NOT NULL UNIQUE
);

CREATE TABLE IF NOT EXISTS silver.trades (
    trade_id     BIGINT       NOT NULL CHECK (trade_id > 0),
    product_id   TEXT         NOT NULL,
    price        NUMERIC      NOT NULL CHECK (price > 0 AND price < 'Infinity'::NUMERIC),
    size         NUMERIC      NOT NULL CHECK (size > 0 AND size < 'Infinity'::NUMERIC),
    side         TEXT         NOT NULL CHECK (side IN ('buy', 'sell')),
    trade_time   TIMESTAMPTZ  NOT NULL,
    ingested_at  TIMESTAMPTZ  NOT NULL,
    loaded_at    TIMESTAMPTZ  NOT NULL,
    batch_id     UUID         NOT NULL,
    PRIMARY KEY (product_id, trade_id),
    FOREIGN KEY (product_id) REFERENCES silver.products(product_id),
    FOREIGN KEY (batch_id) REFERENCES silver.ingestion_batches(batch_id)
);

