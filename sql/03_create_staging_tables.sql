CREATE TABLE IF NOT EXISTS staging.ingestion_batches (
    batch_id      UUID PRIMARY KEY,
    source_id     TEXT NOT NULL,
    product_id    TEXT NOT NULL,
    raw_file_key  TEXT NOT NULL UNIQUE,
    staged_at     TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS staging.trades (
    batch_id      UUID NOT NULL,
    record_index  INTEGER NOT NULL CHECK (record_index >= 0),
    payload       JSONB NOT NULL,
    ingested_at   TIMESTAMPTZ,

    PRIMARY KEY (batch_id, record_index),
    FOREIGN KEY (batch_id)
        REFERENCES staging.ingestion_batches(batch_id)
);