/*
    Silver: Cleaned Reddit comments
    - Removes deleted/removed content
    - Filters to meaningful text (>20 chars)
    - Ready for Cortex SENTIMENT() in Phase 3
*/

WITH source AS (
    SELECT * FROM {{ source('reddit', 'REDDIT_COMMENTS') }}
),

cleaned AS (
    SELECT
        COMMENT_ID,
        POST_ID,
        LOWER(SUBREDDIT)        AS SUBREDDIT,
        AUTHOR,
        BODY,
        SCORE,
        CREATED_UTC,
        PARENT_ID,
        DEPTH,
        SNAPSHOT_DATE,
        LENGTH(BODY)            AS BODY_LENGTH

    FROM source
    WHERE AUTHOR != '[deleted]'
      AND BODY NOT IN ('[deleted]', '[removed]')
      AND LENGTH(BODY) > 20
)

SELECT * FROM cleaned
