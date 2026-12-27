CREATE SCHEMA IF NOT EXISTS streaming;

CREATE TABLE IF NOT EXISTS streaming.market_events (
    topic           TEXT        NOT NULL,
    partition_id    INTEGER     NOT NULL CHECK (partition_id >= 0),
    kafka_offset    BIGINT      NOT NULL CHECK (kafka_offset >= 0),
    schema_version  SMALLINT    NOT NULL CHECK (schema_version > 0),
    source_id       TEXT        NOT NULL,
    product_id      TEXT        NOT NULL,
    event_type      TEXT        NOT NULL CHECK (
        event_type IN ('match', 'last_match', 'heartbeat')
    ),
    received_at     TIMESTAMPTZ NOT NULL CHECK (isfinite(received_at)),
    payload         JSONB       NOT NULL CHECK (jsonb_typeof(payload) = 'object'),
    stored_at       TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),

    PRIMARY KEY (topic, partition_id, kafka_offset)
);