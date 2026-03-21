/*
    Silver: Wikipedia pageviews with moving averages
    - 7-day rolling average per show
    - spike_ratio = today / 7-day avg
    - spike_ratio > 3 = strong breakout signal
*/

WITH source AS (
    SELECT * FROM {{ source('wikipedia', 'WIKI_PAGEVIEWS') }}
),

with_averages AS (
    SELECT
        ARTICLE_TITLE,
        VIEW_DATE,
        VIEWS,
        PROJECT,
        ACCESS,
        AGENT,
        SNAPSHOT_DATE,

        AVG(VIEWS) OVER (
            PARTITION BY ARTICLE_TITLE
            ORDER BY VIEW_DATE
            ROWS BETWEEN 7 PRECEDING AND 1 PRECEDING
        )                                                       AS AVG_VIEWS_7D,

        LAG(VIEWS, 1) OVER (
            PARTITION BY ARTICLE_TITLE
            ORDER BY VIEW_DATE
        )                                                       AS PREV_DAY_VIEWS

    FROM source
)

SELECT
    *,
    CASE
        WHEN AVG_VIEWS_7D > 100
        THEN ROUND(VIEWS / NULLIF(AVG_VIEWS_7D, 0), 2)
        ELSE NULL
    END                                                         AS SPIKE_RATIO,

    VIEWS - COALESCE(PREV_DAY_VIEWS, VIEWS)                     AS VIEWS_DELTA,

    CASE
        WHEN PREV_DAY_VIEWS > 0
        THEN ROUND((VIEWS - PREV_DAY_VIEWS) * 100.0 / PREV_DAY_VIEWS, 1)
        ELSE NULL
    END                                                         AS VIEWS_PCT_CHANGE

FROM with_averages
