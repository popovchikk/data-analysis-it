{{ config(
    materialized='external',
    format='parquet'
) }}

SELECT
    season,
    weathersit,
    COUNT(*) AS hourly_observations,
    COUNT(rentals_count) AS rentals_values_count,
    SUM(rentals_count) AS total_rentals,
    AVG(rentals_count) AS avg_rentals_per_hour,
    MEDIAN(rentals_count) AS median_rentals_per_hour

FROM {{ ref('hourly_rentals') }}

GROUP BY
    season,
    weathersit