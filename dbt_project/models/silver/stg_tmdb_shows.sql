/*
    Silver: Cleaned TMDB show details
    - Normalizes wikipedia_title (underscores to spaces) for JOIN with wiki_pageviews
    - Extracts primary network/platform
*/

WITH source AS (
    SELECT * FROM {{ source('tmdb', 'TMDB_SHOW_DETAILS') }}
),

cleaned AS (
    SELECT
        TMDB_ID,
        NAME                                                    AS SHOW_NAME,
        STATUS,
        TYPE,
        GENRES,
        NUMBER_OF_SEASONS,
        NUMBER_OF_EPISODES,
        NETWORKS,
        HOMEPAGE,
        IN_PRODUCTION,
        LAST_AIR_DATE,
        VOTE_AVERAGE,
        POPULARITY,
        TAGLINE,
        REPLACE(WIKIPEDIA_TITLE, '_', ' ')                      AS WIKIPEDIA_TITLE,
        SPLIT_PART(NETWORKS, ',', 1)                            AS PRIMARY_PLATFORM,
        SNAPSHOT_DATE

    FROM source
    WHERE NAME IS NOT NULL
      AND LENGTH(NAME) > 0
)

SELECT * FROM cleaned
