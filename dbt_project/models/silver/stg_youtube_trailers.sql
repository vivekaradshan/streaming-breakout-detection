/*
    Silver: YouTube trailer stats with relevance filter and velocity
*/

WITH source AS (
    SELECT * FROM {{ source('youtube', 'YOUTUBE_TRAILER_STATS') }}
),

filtered AS (
    SELECT
        VIDEO_ID,
        SHOW_NAME,
        TITLE,
        CHANNEL_TITLE,
        PUBLISHED_AT,
        VIEW_COUNT,
        LIKE_COUNT,
        COMMENT_COUNT,
        SNAPSHOT_DATE,

        LAG(VIEW_COUNT, 1) OVER (
            PARTITION BY VIDEO_ID
            ORDER BY SNAPSHOT_DATE
        )                                                       AS PREV_VIEW_COUNT

    FROM source
    WHERE LOWER(TITLE) LIKE '%' || LOWER(SPLIT_PART(SHOW_NAME, ' ', 1)) || '%'
),

with_velocity AS (
    SELECT
        *,
        VIEW_COUNT - COALESCE(PREV_VIEW_COUNT, VIEW_COUNT)      AS DAILY_VIEW_DELTA,

        CASE
            WHEN VIEW_COUNT > 0
            THEN ROUND((LIKE_COUNT + COMMENT_COUNT) * 1000.0 / VIEW_COUNT, 2)
            ELSE 0
        END                                                     AS ENGAGEMENT_PER_1K

    FROM filtered
)

SELECT * FROM with_velocity
