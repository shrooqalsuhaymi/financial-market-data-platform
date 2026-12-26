WITH date_bounds AS (
    SELECT
        MIN((trade_time AT TIME ZONE 'UTC')::DATE) AS min_date,
        MAX((trade_time AT TIME ZONE 'UTC')::DATE) AS max_date

    FROM {{ source('silver', 'trades') }}
),

calendar AS (
    SELECT generate_series(
        min_date::TIMESTAMP,
        max_date::TIMESTAMP,
        INTERVAL '1 day'
    )::DATE AS calendar_date

    FROM date_bounds
)

SELECT
    TO_CHAR(calendar_date, 'YYYYMMDD')::INTEGER AS date_id,
    calendar_date AS date,
    EXTRACT(YEAR FROM calendar_date)::INTEGER AS year,
    EXTRACT(MONTH FROM calendar_date)::INTEGER AS month,
    EXTRACT(DAY FROM calendar_date)::INTEGER AS day,
    EXTRACT(ISODOW FROM calendar_date)::INTEGER AS day_of_week

FROM calendar