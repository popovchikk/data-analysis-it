WITH row_counts AS (
    SELECT
        (SELECT COUNT(*) FROM {{ source('raw', 'hour') }}) AS raw_rows,

        (SELECT COUNT(*) FROM {{ ref('staging') }}) AS staging_rows,

        (SELECT COUNT(*) FROM {{ ref('quarantine') }}) AS quarantine_rows
)

SELECT *
FROM row_counts

WHERE raw_rows <> staging_rows + quarantine_rows