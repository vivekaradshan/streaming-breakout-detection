/*
    Gold: Subreddit-level sentiment summary
    Aggregates Cortex sentiment scores per subreddit for platform comparison.
*/

{{
    config(materialized='table')
}}

SELECT
    SUBREDDIT,
    COUNT(*)                                                                AS TOTAL_COMMENTS,
    ROUND(AVG(SENTIMENT_SCORE), 3)                                          AS AVG_SENTIMENT,
    SUM(CASE WHEN SENTIMENT_LABEL = 'positive' THEN 1 ELSE 0 END)          AS POSITIVE_COUNT,
    SUM(CASE WHEN SENTIMENT_LABEL = 'neutral'  THEN 1 ELSE 0 END)          AS NEUTRAL_COUNT,
    SUM(CASE WHEN SENTIMENT_LABEL = 'negative' THEN 1 ELSE 0 END)          AS NEGATIVE_COUNT,
    ROUND(
        SUM(CASE WHEN SENTIMENT_LABEL = 'positive' THEN 1 ELSE 0 END)
        * 100.0 / COUNT(*), 1
    )                                                                       AS POSITIVE_PCT,
    ROUND(
        SUM(CASE WHEN SENTIMENT_LABEL = 'negative' THEN 1 ELSE 0 END)
        * 100.0 / COUNT(*), 1
    )                                                                       AS NEGATIVE_PCT,
    CURRENT_TIMESTAMP()                                                     AS CALCULATED_AT

FROM {{ ref('stg_reddit_comments_sentiment') }}

GROUP BY SUBREDDIT
ORDER BY AVG_SENTIMENT DESC
