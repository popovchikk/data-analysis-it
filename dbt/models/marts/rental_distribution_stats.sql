{{ config(
    materialized='external',
    format='parquet'
) }}

SELECT
    COUNT(*) AS observations_count,
    COUNT(DISTINCT rentals_count) AS distinct_rentals_values,
    MIN(rentals_count) AS min_rentals_count,

    QUANTILE_CONT(rentals_count, 0.25) AS q1_rentals_count,
    QUANTILE_CONT(rentals_count, 0.50) AS median_rentals_count,
    QUANTILE_CONT(rentals_count, 0.75) AS q3_rentals_count,

    QUANTILE_CONT(rentals_count, 0.90) AS p90_rentals_count,
    QUANTILE_CONT(rentals_count, 0.95) AS p95_rentals_count,
    QUANTILE_CONT(rentals_count, 0.99) AS p99_rentals_count,

    AVG(rentals_count) AS avg_rentals_count,
    MAX(rentals_count) AS max_rentals_count

FROM {{ ref('hourly_rental_values') }}