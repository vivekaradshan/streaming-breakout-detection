/*
    Silver: Cleaned Reddit posts
    - Removes deleted authors
    - Adds discussion_intensity metric
    - Normalizes subreddit names to lowercase
*/

WITH source AS (
    SELECT * FROM {{ source('reddit', 'REDDIT_POSTS') }}
),

cleaned AS (
    SELECT
        POST_ID,
        LOWER(SUBREDDIT)                          AS SUBREDDIT,
        TITLE,
        SELFTEXT,
        AUTHOR,
        SCORE,
        UPVOTE_RATIO,
        NUM_COMMENTS,
        CREATED_UTC,
        URL,
        COALESCE(LINK_FLAIR_TEXT, 'none')         AS FLAIR,
        IS_SELF,
        PERMALINK,
        SNAPSHOT_DATE,
        ROUND(SCORE * LOG(2, GREATEST(NUM_COMMENTS, 1)), 2) AS DISCUSSION_INTENSITY,
        ROUND(DATEDIFF('hour', TRY_TO_TIMESTAMP(CREATED_UTC), TRY_TO_TIMESTAMP(SNAPSHOT_DATE)), 1) AS AGE_HOURS

    FROM source
    WHERE AUTHOR != '[deleted]'
      AND TITLE IS NOT NULL
      AND LENGTH(TITLE) > 5
)

SELECT * FROM cleaned
