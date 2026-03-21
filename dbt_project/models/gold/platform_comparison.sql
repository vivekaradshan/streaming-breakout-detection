/*
    GOLD: Platform Comparison Summary
    Aggregates by streaming platform — Netflix vs Prime vs Disney+
*/

WITH show_scores AS (
    SELECT * FROM {{ ref('show_momentum_score') }}
),

providers AS (
    SELECT * FROM {{ ref('stg_tmdb_providers') }}
),

platform_shows AS (
    SELECT
        P.PROVIDER_NAME                             AS PLATFORM,
        S.TMDB_ID,
        S.SHOW_NAME,
        S.MOMENTUM_SCORE,
        S.MOMENTUM_RANK,
        S.IS_BREAKOUT,
        S.WIKI_SPIKE_RATIO,
        S.VOTE_AVERAGE,
        S.TMDB_POPULARITY,
        S.GENRES,
        S.REDDIT_COMMENTS_7D,
        S.TOTAL_TRAILER_VIEWS
    FROM show_scores S
    INNER JOIN providers P
        ON S.TMDB_ID = P.TMDB_ID
)

SELECT
    PLATFORM,
    COUNT(DISTINCT TMDB_ID)                         AS TOTAL_SHOWS,
    SUM(CASE WHEN IS_BREAKOUT THEN 1 ELSE 0 END)   AS BREAKOUT_SHOWS,
    ROUND(AVG(MOMENTUM_SCORE), 1)                   AS AVG_MOMENTUM_SCORE,
    MAX(MOMENTUM_SCORE)                             AS MAX_MOMENTUM_SCORE,
    ROUND(AVG(VOTE_AVERAGE), 2)                     AS AVG_RATING,
    ROUND(AVG(TMDB_POPULARITY), 1)                  AS AVG_POPULARITY,
    SUM(COALESCE(REDDIT_COMMENTS_7D, 0))            AS TOTAL_REDDIT_COMMENTS,
    SUM(COALESCE(TOTAL_TRAILER_VIEWS, 0))           AS TOTAL_YOUTUBE_VIEWS,
    MAX_BY(SHOW_NAME, MOMENTUM_SCORE)               AS TOP_SHOW,
    MAX(MOMENTUM_SCORE)                             AS TOP_SHOW_SCORE,
    CURRENT_TIMESTAMP()                             AS CALCULATED_AT

FROM platform_shows
GROUP BY PLATFORM
ORDER BY AVG_MOMENTUM_SCORE DESC
