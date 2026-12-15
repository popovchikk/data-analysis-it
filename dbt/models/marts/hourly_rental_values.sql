{{ config(
    materialized='external',
    format='parquet'
) }}

SELECT
    dteday,
    hr,
    season,
    weathersit,
    rentals_count

FROM {{ ref('hourly_rentals') }}

WHERE rentals_count IS NOT NULL