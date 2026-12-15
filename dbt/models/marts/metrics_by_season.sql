{{ config(
    materialized='external',
    format='parquet'
) }}

WITH season_aggregates AS (
    SELECT
        season,
        COUNT(*) AS hourly_observations,
        COUNT(rentals_count) AS rentals_values_count,
        SUM(rentals_count) AS total_rentals,
        AVG(rentals_count) AS avg_rentals_per_hour,
        MEDIAN(rentals_count) AS median_rentals_per_hour

    FROM {{ ref('hourly_rentals') }}

    GROUP BY season
),

season_with_denominator AS (
    SELECT
        *,
        SUM(total_rentals) OVER () AS all_seasons_total_rentals

    FROM season_aggregates
)

SELECT
    season,
    hourly_observations,
    rentals_values_count,
    total_rentals,
    avg_rentals_per_hour,
    median_rentals_per_hour,
    all_seasons_total_rentals,

    CASE
        WHEN all_seasons_total_rentals IS NULL
          OR all_seasons_total_rentals = 0
            THEN NULL
        ELSE 100.0 * total_rentals / all_seasons_total_rentals
    END AS season_share_pct

FROM season_with_denominator