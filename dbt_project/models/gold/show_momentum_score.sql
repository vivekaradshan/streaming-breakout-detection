/*
    GOLD: Show Momentum Score
    Combines 4 signals into one composite momentum score per show.
    Wikipedia spike (30%) + Reddit discussion (25%) + YouTube views (20%) + TMDB popularity (25%)
*/

WITH reddit_by_subreddit AS (
    SELECT
        SUBREDDIT,
        COUNT(DISTINCT POST_ID)              AS TOTAL_POSTS,
        SUM(SCORE)                           AS TOTAL_SCORE,
        SUM(NUM_COMMENTS)                    AS TOTAL_COMMENTS,
        AVG(DISCUSSION_INTENSITY)            AS AVG_INTENSITY
    FROM {{ ref('stg_reddit_posts') }}
    GROUP BY SUBREDDIT
),

wiki_signal AS (
    SELECT
        ARTICLE_TITLE,
        VIEW_DATE,
        VIEWS,
        AVG_VIEWS_7D,
        SPIKE_RATIO,
        VIEWS_DELTA,
        VIEWS_PCT_CHANGE,
        ROW_NUMBER() OVER (
            PARTITION BY ARTICLE_TITLE
            ORDER BY VIEW_DATE DESC
        ) AS RN
    FROM {{ ref('stg_wiki_pageviews') }}
    WHERE SPIKE_RATIO IS NOT NULL
),

wiki_latest AS (
    SELECT * FROM wiki_signal WHERE RN = 1
),

youtube_signal AS (
    SELECT
        SHOW_NAME,
        SUM(VIEW_COUNT)                      AS TOTAL_TRAILER_VIEWS,
        SUM(LIKE_COUNT)                      AS TOTAL_LIKES,
        SUM(COMMENT_COUNT)                   AS TOTAL_COMMENTS,
        AVG(ENGAGEMENT_PER_1K)               AS AVG_ENGAGEMENT_PER_1K,
        COUNT(DISTINCT VIDEO_ID)             AS TRAILER_COUNT
    FROM {{ ref('stg_youtube_trailers') }}
    GROUP BY SHOW_NAME
),

tmdb_base AS (
    SELECT
        T.TMDB_ID,
        T.SHOW_NAME,
        T.WIKIPEDIA_TITLE,
        T.PRIMARY_PLATFORM,
        T.GENRES,
        T.STATUS,
        T.LAST_AIR_DATE,
        T.VOTE_AVERAGE,
        T.POPULARITY                         AS TMDB_POPULARITY,
        TR.TRENDING_RANK,
        TR.SNAPSHOT_DATE                     AS TRENDING_DATE
    FROM {{ ref('stg_tmdb_shows') }} T
    LEFT JOIN {{ source('tmdb', 'TMDB_TRENDING_SHOWS') }} TR
        ON T.TMDB_ID = TR.TMDB_ID
),

combined AS (
    SELECT
        TB.TMDB_ID,
        TB.SHOW_NAME,
        TB.PRIMARY_PLATFORM,
        TB.GENRES,
        TB.STATUS,
        TB.LAST_AIR_DATE,
        TB.VOTE_AVERAGE,
        TB.TMDB_POPULARITY,
        TB.TRENDING_RANK,

        WL.VIEWS                             AS WIKI_VIEWS_LATEST,
        WL.AVG_VIEWS_7D                     AS WIKI_AVG_7D,
        WL.SPIKE_RATIO                      AS WIKI_SPIKE_RATIO,
        WL.VIEWS_DELTA                      AS WIKI_VIEWS_DELTA,
        WL.VIEW_DATE                        AS WIKI_LATEST_DATE,

        YT.TOTAL_TRAILER_VIEWS,
        YT.TOTAL_LIKES                      AS YT_TOTAL_LIKES,
        YT.AVG_ENGAGEMENT_PER_1K            AS YT_ENGAGEMENT,
        YT.TRAILER_COUNT,

        RB.TOTAL_POSTS                      AS REDDIT_POSTS_7D,
        RB.TOTAL_COMMENTS                   AS REDDIT_COMMENTS_7D,
        RB.AVG_INTENSITY                    AS REDDIT_AVG_INTENSITY

    FROM tmdb_base TB

    LEFT JOIN wiki_latest WL
        ON TB.WIKIPEDIA_TITLE = WL.ARTICLE_TITLE

    LEFT JOIN youtube_signal YT
        ON LOWER(SPLIT_PART(YT.SHOW_NAME, ' ', 1)) = LOWER(SPLIT_PART(TB.SHOW_NAME, ' ', 1))
        AND LENGTH(SPLIT_PART(TB.SHOW_NAME, ' ', 1)) >= 3

    LEFT JOIN reddit_by_subreddit RB
        ON (TB.PRIMARY_PLATFORM ILIKE '%Netflix%' AND RB.SUBREDDIT = 'netflix')
        OR (TB.PRIMARY_PLATFORM ILIKE '%Amazon%' AND RB.SUBREDDIT = 'primevideo')
        OR (TB.PRIMARY_PLATFORM ILIKE '%Disney%' AND RB.SUBREDDIT = 'disneyplus')
        OR (TB.PRIMARY_PLATFORM ILIKE '%HBO%' AND RB.SUBREDDIT = 'hbomax')
        OR (TB.PRIMARY_PLATFORM ILIKE '%Hulu%' AND RB.SUBREDDIT = 'hulu')
        OR (TB.PRIMARY_PLATFORM ILIKE '%Apple%' AND RB.SUBREDDIT = 'appletv')
        OR (TB.PRIMARY_PLATFORM ILIKE '%Peacock%' AND RB.SUBREDDIT = 'peacock')
),

scored AS (
    SELECT
        *,
        ROUND(PERCENT_RANK() OVER (ORDER BY COALESCE(WIKI_SPIKE_RATIO, 0)) * 100, 1)   AS WIKI_SCORE,
        ROUND(PERCENT_RANK() OVER (ORDER BY COALESCE(TOTAL_TRAILER_VIEWS, 0)) * 100, 1) AS YOUTUBE_SCORE,
        ROUND(PERCENT_RANK() OVER (ORDER BY COALESCE(REDDIT_COMMENTS_7D, 0)) * 100, 1)  AS REDDIT_SCORE,
        ROUND(PERCENT_RANK() OVER (ORDER BY COALESCE(TMDB_POPULARITY, 0)) * 100, 1)     AS TMDB_SCORE
    FROM combined
),

final AS (
    SELECT
        *,
        ROUND(
            WIKI_SCORE * 0.30
            + REDDIT_SCORE * 0.25
            + YOUTUBE_SCORE * 0.20
            + TMDB_SCORE * 0.25
        , 1) AS MOMENTUM_SCORE,

        CASE
            WHEN (WIKI_SCORE * 0.30 + REDDIT_SCORE * 0.25
                  + YOUTUBE_SCORE * 0.20 + TMDB_SCORE * 0.25) > 75
            THEN TRUE
            ELSE FALSE
        END AS IS_BREAKOUT,

        -- Why is this show trending?
        CASE
            WHEN STATUS = 'Returning Series'
                 AND TRY_TO_DATE(LAST_AIR_DATE) >= DATEADD('month', -2, CURRENT_DATE())
            THEN 'New episodes'
            WHEN STATUS = 'Returning Series'
                 AND TRY_TO_DATE(LAST_AIR_DATE) < DATEADD('month', -2, CURRENT_DATE())
            THEN 'Anticipation/news'
            WHEN STATUS IN ('Ended', 'Canceled')
            THEN 'Legacy buzz'
            WHEN STATUS = 'In Production'
            THEN 'Pre-release hype'
            ELSE 'Unknown'
        END AS MOMENTUM_REASON,

        CURRENT_TIMESTAMP() AS CALCULATED_AT
    FROM scored
)

SELECT
    *,
    RANK() OVER (ORDER BY MOMENTUM_SCORE DESC) AS MOMENTUM_RANK
FROM final
ORDER BY MOMENTUM_SCORE DESC
