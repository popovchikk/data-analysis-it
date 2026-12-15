SELECT
    dteday,
    hr,
    COUNT(*) AS duplicate_count

FROM {{ ref('hourly_rentals') }}

GROUP BY
    dteday,
    hr

HAVING COUNT(*) > 1