{{
    config(
        materialized='incremental',
        unique_key=['product_id', 'minute_start_utc'],
        incremental_strategy='delete+insert',
        on_schema_change='fail'
    )
}}

WITH

{% if is_incremental() %}

changed_minutes AS (
    SELECT DISTINCT
        product_id,
        DATE_TRUNC(
            'minute', trade_time AT TIME ZONE 'UTC'
        ) AS minute_start_utc

    FROM {{ source('silver', 'trades') }}

    WHERE loaded_at >= (
        SELECT COALESCE(
            MAX(last_trade_loaded_at),
            '-infinity'::TIMESTAMPTZ
        )
        FROM {{ this }}
    )
),

{% endif %}

minute_trades AS (
    SELECT
        t.product_id,
        t.trade_id,
        t.trade_time,
        t.price,
        t.size,
        t.loaded_at,

        DATE_TRUNC(
            'minute', t.trade_time AT TIME ZONE 'UTC'
        ) AS minute_start_utc

    FROM {{ source('silver', 'trades') }} AS t

    {% if is_incremental() %}

    INNER JOIN changed_minutes AS c
        ON t.product_id = c.product_id
        AND DATE_TRUNC(
            'minute', t.trade_time AT TIME ZONE 'UTC'
        ) = c.minute_start_utc

    {% endif %}
),

aggregated AS (
    SELECT
        product_id,
        minute_start_utc,

        COUNT(*) AS trade_count,
        SUM(size) AS trading_volume,
        SUM(price * size) AS quote_volume,

        (ARRAY_AGG(
            price ORDER BY trade_time, trade_id
        ))[1] AS open_price,

        MAX(price) AS high_price,
        MIN(price) AS low_price,

        (ARRAY_AGG(
            price ORDER BY trade_time DESC, trade_id DESC
        ))[1] AS close_price,

        MAX(loaded_at) AS last_trade_loaded_at

    FROM minute_trades
    GROUP BY product_id, minute_start_utc
)

SELECT
    product_id,

    TO_CHAR(minute_start_utc, 'YYYYMMDD')::INTEGER AS date_id,

    EXTRACT(HOUR FROM minute_start_utc)::INTEGER * 60
        + EXTRACT(MINUTE FROM minute_start_utc)::INTEGER AS time_id,

    minute_start_utc,
    trade_count,
    trading_volume,
    quote_volume,
    open_price,
    high_price,
    low_price,
    close_price,

    quote_volume / NULLIF(trading_volume, 0) AS vwap,

    last_trade_loaded_at

FROM aggregated