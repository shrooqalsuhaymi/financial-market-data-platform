SELECT
    hour * 60 + minute AS time_id,
    hour,
    minute

FROM generate_series(0, 23) AS hours(hour)

CROSS JOIN generate_series(0, 59) AS minutes(minute)