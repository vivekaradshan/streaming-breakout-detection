/*
    Silver: Reddit comments with Snowflake Cortex sentiment scores
    - Deduplicates by COMMENT_ID (latest snapshot wins)
    - Filters deleted/removed/short comments
    - Calls SENTIMENT() once per row (avoids double computation)
*/

{{
    config(materialized='view')
}}

WITH deduped AS (
    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY COMMENT_ID
            ORDER BY SNAPSHOT_DATE DESC
        ) AS RN
    FROM {{ source('reddit', 'REDDIT_COMMENTS') }}
    WHERE AUTHOR != '[deleted]'
      AND BODY NOT IN ('[deleted]', '[removed]')
      AND LENGTH(BODY) > 20
),

with_sentiment AS (
    SELECT
        COMMENT_ID,
        POST_ID,
        LOWER(SUBREDDIT)                        AS SUBREDDIT,
        AUTHOR,
        BODY,
        SCORE,
        CREATED_UTC,
        PARENT_ID,
        DEPTH,
        SNAPSHOT_DATE,
        LENGTH(BODY)                            AS BODY_LENGTH,
        SNOWFLAKE.CORTEX.SENTIMENT(BODY)        AS SENTIMENT_SCORE
    FROM deduped
    WHERE RN = 1
)

SELECT
    *,
    CASE
        WHEN SENTIMENT_SCORE >= 0.3  THEN 'positive'
        WHEN SENTIMENT_SCORE <= -0.3 THEN 'negative'
        ELSE 'neutral'
    END AS SENTIMENT_LABEL
FROM with_sentiment
