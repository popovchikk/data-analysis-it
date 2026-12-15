{{ config(
    materialized='external',
    format='parquet'
) }}

SELECT
    instant,
    dteday,
    season,
    yr,
    mnth,
    hr,
    holiday,
    weekday,
    workingday,
    weathersit,
    temp,
    atemp,
    hum,
    windspeed,
    casual,
    registered,
    cnt,
    quality_rule_ids,
    quarantine_reason

FROM {{ ref('int_hourly_quality') }}

WHERE quality_rule_ids <> ''