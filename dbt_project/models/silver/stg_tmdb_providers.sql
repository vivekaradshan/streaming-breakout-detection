/*
    Silver: Cleaned watch providers
    - Filters to major streaming platforms only
    - Subscription tier only (flatrate)
*/

WITH source AS (
    SELECT * FROM {{ source('tmdb', 'TMDB_WATCH_PROVIDERS') }}
),

major_platforms AS (
    SELECT DISTINCT
        TMDB_ID,
        SHOW_NAME,
        PROVIDER_NAME,
        PROVIDER_TYPE,
        COUNTRY,
        SNAPSHOT_DATE
    FROM source
    WHERE PROVIDER_NAME IN (
        'Netflix', 'Netflix Standard with Ads',
        'Amazon Prime Video',
        'Disney Plus',
        'HBO Max',
        'Hulu',
        'Apple TV Plus',
        'Peacock', 'Peacock Premium Plus',
        'Paramount Plus'
    )
    AND PROVIDER_TYPE = 'flatrate'
)

SELECT * FROM major_platforms
