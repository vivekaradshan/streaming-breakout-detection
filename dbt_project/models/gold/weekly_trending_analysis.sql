/*
    GOLD: Weekly Trending Analysis
    Time-series of Wikipedia pageviews joined with TMDB metadata
*/

WITH wiki_daily AS (
    SELECT
        ARTICLE_TITLE,
        VIEW_DATE,
        VIEWS,
        AVG_VIEWS_7D,
        SPIKE_RATIO,
        VIEWS_DELTA,
        VIEWS_PCT_CHANGE
    FROM {{ ref('stg_wiki_pageviews') }}
),

show_metadata AS (
    SELECT
        TMDB_ID,
        SHOW_NAME,
        WIKIPEDIA_TITLE,
        PRIMARY_PLATFORM,
        GENRES,
        VOTE_AVERAGE,
        POPULARITY AS TMDB_POPULARITY
    FROM {{ ref('stg_tmdb_shows') }}
),

combined AS (
    SELECT
        SM.TMDB_ID,
        SM.SHOW_NAME,
        SM.PRIMARY_PLATFORM,
        SM.GENRES,
        SM.VOTE_AVERAGE,
        SM.TMDB_POPULARITY,
        WD.VIEW_DATE,
        WD.VIEWS                        AS WIKI_VIEWS,
        WD.AVG_VIEWS_7D                 AS WIKI_AVG_7D,
        WD.SPIKE_RATIO                  AS WIKI_SPIKE_RATIO,
        WD.VIEWS_DELTA                  AS WIKI_VIEWS_DELTA,
        WD.VIEWS_PCT_CHANGE             AS WIKI_PCT_CHANGE
    FROM wiki_daily WD
    INNER JOIN show_metadata SM
        ON WD.ARTICLE_TITLE = SM.WIKIPEDIA_TITLE
)

SELECT
    *,
    CASE
        WHEN WIKI_SPIKE_RATIO >= 3.0 THEN 'major_spike'
        WHEN WIKI_SPIKE_RATIO >= 2.0 THEN 'moderate_spike'
        WHEN WIKI_SPIKE_RATIO >= 1.5 THEN 'mild_spike'
        ELSE 'normal'
    END AS SPIKE_CATEGORY,
    CURRENT_TIMESTAMP() AS CALCULATED_AT
FROM combined
ORDER BY SHOW_NAME, VIEW_DATE
