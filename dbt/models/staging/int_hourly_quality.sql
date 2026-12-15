{{ config(materialized='ephemeral') }}

WITH base AS (
    SELECT
        CAST(instant AS INTEGER) AS instant,
        TRY_CAST(dteday AS DATE) AS dteday,
        CAST(season AS INTEGER) AS season,
        CAST(yr AS INTEGER) AS yr,
        CAST(mnth AS INTEGER) AS mnth,
        CAST(hr AS INTEGER) AS hr,
        CAST(holiday AS INTEGER) AS holiday,
        CAST(weekday AS INTEGER) AS weekday,
        CAST(workingday AS INTEGER) AS workingday,
        CAST(weathersit AS INTEGER) AS weathersit,
        CAST(temp AS DOUBLE) AS temp,
        CAST(atemp AS DOUBLE) AS atemp,
        CAST(hum AS DOUBLE) AS hum,
        CAST(windspeed AS DOUBLE) AS windspeed,
        CAST(casual AS INTEGER) AS casual,
        CAST(registered AS INTEGER) AS registered,
        CAST(cnt AS INTEGER) AS cnt,

        COUNT(*) OVER (
            PARTITION BY
                TRY_CAST(dteday AS DATE),
                CAST(hr AS INTEGER)
        ) AS key_count

    FROM {{ source('raw', 'hour') }}
),

quality AS (
    SELECT
        *,

        CONCAT_WS(
            ';',
            CASE
                WHEN dteday IS NOT NULL
                 AND hr IS NOT NULL
                 AND key_count > 1
                THEN 'UQ01'
            END,
            CASE
                WHEN dteday IS NULL
                  OR hr IS NULL
                  OR season IS NULL
                  OR weathersit IS NULL
                  OR cnt IS NULL
                THEN 'CM01'
            END,
            CASE
                WHEN cnt IS NOT NULL AND cnt < 0
                THEN 'RG01'
            END,
            CASE
                WHEN hr IS NOT NULL AND (hr < 0 OR hr > 23)
                THEN 'RG02'
            END,
            CASE
                WHEN casual IS NOT NULL
                 AND registered IS NOT NULL
                 AND cnt IS NOT NULL
                 AND casual + registered <> cnt
                THEN 'CONS01'
            END
        ) AS quality_rule_ids,

        CONCAT_WS(
            ';',
            CASE
                WHEN season IS NOT NULL
                 AND season NOT IN (1, 2, 3, 4)
                THEN 'CAT01'
            END,
            CASE
                WHEN weathersit IS NOT NULL
                 AND weathersit NOT IN (1, 2, 3, 4)
                THEN 'CAT02'
            END
        ) AS quality_flag_ids,

        CONCAT_WS(
            '; ',
            CASE
                WHEN season IS NOT NULL
                 AND season NOT IN (1, 2, 3, 4)
                THEN 'недопустимый код season'
            END,
            CASE
                WHEN weathersit IS NOT NULL
                 AND weathersit NOT IN (1, 2, 3, 4)
                THEN 'недопустимый код weathersit'
            END
        ) AS quality_flag_reason,

        CONCAT_WS(
            '; ',
            CASE
                WHEN dteday IS NOT NULL
                 AND hr IS NOT NULL
                 AND key_count > 1
                THEN 'дубликат dteday + hr'
            END,
            CASE
                WHEN dteday IS NULL
                  OR hr IS NULL
                  OR season IS NULL
                  OR weathersit IS NULL
                  OR cnt IS NULL
                THEN 'пропуск значимого поля'
            END,
            CASE
                WHEN cnt IS NOT NULL AND cnt < 0
                THEN 'отрицательное cnt'
            END,
            CASE
                WHEN hr IS NOT NULL AND (hr < 0 OR hr > 23)
                THEN 'hr вне диапазона 0..23'
            END,
            CASE
                WHEN casual IS NOT NULL
                 AND registered IS NOT NULL
                 AND cnt IS NOT NULL
                 AND casual + registered <> cnt
                THEN 'casual + registered != cnt'
            END
        ) AS quarantine_reason

    FROM base
)

SELECT *
FROM quality