CREATE SCHEMA IF NOT EXISTS control;

CREATE TABLE IF NOT EXISTS control.pipeline_state (
    source_id                TEXT        NOT NULL,
    product_id               TEXT        NOT NULL,
    baseline_trade_id        BIGINT      NOT NULL,
    last_completed_trade_id  BIGINT      NOT NULL,
    updated_at               TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,

    PRIMARY KEY (source_id, product_id),

    CHECK (baseline_trade_id > 0),
    CHECK (last_completed_trade_id >= baseline_trade_id)
);