{{ config(
    materialized='external',
    format='parquet'
) }}

SELECT
    COUNT(*) AS hourly_observations,
    COUNT(rentals_count) AS rentals_values_count,
    COUNT(*) - COUNT(rentals_count) AS rentals_null_count,
    COALESCE(SUM(rentals_count), 0) AS total_rentals,
    AVG(rentals_count) AS avg_rentals_per_hour,
    MEDIAN(rentals_count) AS median_rentals_per_hour,
    MIN(rentals_count) AS min_rentals_per_hour,
    MAX(rentals_count) AS max_rentals_per_hour,
    MIN(dteday) AS first_observation_date,
    MAX(dteday) AS last_observation_date

FROM {{ ref('hourly_rentals') }}