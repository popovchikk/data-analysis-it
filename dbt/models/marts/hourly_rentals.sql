{{ config(
    materialized='external',
    format='parquet'
) }}

SELECT
    CAST(dteday AS DATE) AS dteday,
    CAST(hr AS INTEGER) AS hr,
    CAST(season AS INTEGER) AS season,
    CAST(weathersit AS INTEGER) AS weathersit,
    CAST(yr AS INTEGER) AS yr,
    CAST(mnth AS INTEGER) AS mnth,
    CAST(weekday AS INTEGER) AS weekday,
    CAST(workingday AS INTEGER) AS workingday,
    CAST(holiday AS INTEGER) AS holiday,
    CAST(temp AS DOUBLE) AS temp,
    CAST(atemp AS DOUBLE) AS atemp,
    CAST(hum AS DOUBLE) AS hum,
    CAST(windspeed AS DOUBLE) AS windspeed,
    CAST(cnt AS BIGINT) AS rentals_count,
    CAST(casual AS BIGINT) AS casual_rentals_count,
    CAST(registered AS BIGINT) AS registered_rentals_count,
    CAST(quality_flag_ids AS VARCHAR) AS quality_flag_ids,
    CAST(quality_flag_reason AS VARCHAR) AS quality_flag_reason

FROM {{ ref('staging') }}