CREATE TABLE IF NOT EXISTS staging.rejected_trades (
    batch_id          UUID NOT NULL,
    record_index      INTEGER NOT NULL CHECK (record_index >= 0),
    product_id        TEXT NOT NULL,
    source_id         TEXT NOT NULL,
    raw_file_key      TEXT NOT NULL,
    payload           JSONB NOT NULL,
    ingested_at       TIMESTAMPTZ,
    rejection_reasons TEXT[] NOT NULL
                      CHECK (cardinality(rejection_reasons) > 0),
    rejected_at       TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,

    PRIMARY KEY (batch_id, record_index)
);