# Streaming Breakout Detection Pipeline

A data engineering portfolio project that detects when TV shows "break out" on streaming platforms by combining signals from four public data sources into a composite momentum score.

**Stack**: Python · Fivetran Custom Connectors · Snowflake · dbt Cloud · Snowflake Cortex

---

## What It Does

A show "breaks out" when multiple signals spike simultaneously — Reddit erupts with discussion, Wikipedia pageviews surge, YouTube trailers rack up views, and TMDB popularity climbs. This pipeline captures all four signals, normalises them, and produces a ranked **Momentum Score** per show daily.

### Key Output: `show_momentum_score`

| Signal | Weight | Source |
|---|---|---|
| Wikipedia pageview spike ratio | 30% | Wikimedia API |
| Reddit discussion intensity | 25% | Reddit public JSON |
| YouTube trailer views | 20% | YouTube Data API |
| TMDB popularity score | 25% | TMDB API |

A show scoring above 75 is flagged `IS_BREAKOUT = TRUE`, with a `MOMENTUM_REASON` explaining why it's trending (new episodes, legacy buzz, pre-release hype, etc.).

---

## Architecture

![Architecture Diagram](architecture_diagram_data_flow.svg)

```
┌─────────────────────────────────────────────────────┐
│              DATA INGESTION (Fivetran)               │
│                                                     │
│  Reddit (.json)  TMDB API  Wikipedia API  YouTube   │
│       │              │           │            │      │
└───────┼──────────────┼───────────┼────────────┼──────┘
        │              │           │            │
        ▼              ▼           ▼            ▼
┌─────────────────────────────────────────────────────┐
│           SNOWFLAKE — BRONZE (Raw Tables)            │
│  reddit_posts      tmdb_trending_shows  wiki_pageviews│
│  reddit_comments   tmdb_show_details   youtube_stats │
│                    tmdb_watch_providers               │
└─────────────────────────────────────────────────────┘
                          │
                          ▼
┌─────────────────────────────────────────────────────┐
│              dbt SILVER LAYER (Views)                │
│  stg_reddit_posts          [discussion_intensity]    │
│  stg_reddit_comments_sentiment  [Cortex SENTIMENT()] │
│  stg_tmdb_shows            [normalised wiki title]   │
│  stg_tmdb_providers        [flatrate only]           │
│  stg_wiki_pageviews        [7d avg, spike_ratio]     │
│  stg_youtube_trailers      [engagement_per_1k]       │
└─────────────────────────────────────────────────────┘
                          │
                          ▼
┌─────────────────────────────────────────────────────┐
│              dbt GOLD LAYER (Tables)                 │
│  show_momentum_score       ← core breakout model     │
│  subreddit_sentiment_summary                         │
│  platform_comparison                                 │
│  weekly_trending_analysis                            │
└─────────────────────────────────────────────────────┘
```

---

## Data Sources & Connectors

### 1. Reddit (`reddit-connector-noauth/`)
- **Auth**: None — uses public `reddit.com/r/{sub}.json` endpoints
- **Rate limit**: ~10 req/min; syncs 8 subreddits in ~6.5 minutes
- **Subreddits**: `television`, `netflix`, `hbomax`, `PrimeVideo`, `DisneyPlus`, `hulu`, `appletv`, `peacock`
- **Tables**: `reddit_posts`, `reddit_comments`
- **Delta detection**: tracks `last_post_utc` per subreddit in state; skips already-seen posts

### 2. TMDB (`tmdb-connector/`)
- **Auth**: Read Access Token (Bearer JWT) from [themoviedb.org](https://themoviedb.org)
- **Rate limit**: 40 req/s
- **Discovery**: trending weekly (60 shows) + top 20 per platform via `/discover/tv` + recently changed via `/tv/changes`
- **Tables**: `tmdb_trending_shows`, `tmdb_show_details`, `tmdb_watch_providers`

### 3. Wikipedia (`wikipedia-connector/`)
- **Auth**: None — free Wikimedia Analytics API
- **Tables**: `wiki_pageviews`, `wiki_top_articles`
- **Note**: ~24h API delay; connector uses a 2-day lookback window

### 4. YouTube (`youtube-connector/`)
- **Auth**: Google Cloud YouTube Data API v3 key
- **Quota**: 10,000 units/day (search = 100 units, video stats = 1 unit)
- **Tables**: `youtube_trailer_stats`, `youtube_search_results`

---

## dbt Models

### Silver Layer (Views)

| Model | Description |
|---|---|
| `stg_reddit_posts` | Cleaned posts + `discussion_intensity = score × log(comments + 1)` |
| `stg_reddit_comments` | Deduped, filtered comments (length > 20, not deleted) |
| `stg_reddit_comments_sentiment` | Adds `SNOWFLAKE.CORTEX.SENTIMENT()` score + positive/neutral/negative label |
| `stg_tmdb_shows` | Normalises `wikipedia_title` for JOIN; extracts `primary_platform` |
| `stg_tmdb_providers` | Filters to flatrate (subscription) providers only |
| `stg_wiki_pageviews` | Adds 7-day rolling avg, `spike_ratio`, day-over-day delta |
| `stg_youtube_trailers` | Adds `engagement_per_1k`, daily view velocity |

### Gold Layer (Tables)

| Model | Description |
|---|---|
| `show_momentum_score` | Core model — composite score, `IS_BREAKOUT` flag, `MOMENTUM_REASON` |
| `subreddit_sentiment_summary` | Sentiment breakdown (positive/neutral/negative %) per subreddit |
| `platform_comparison` | Cross-platform benchmarks — avg momentum, top show, Reddit + YouTube totals |
| `weekly_trending_analysis` | Time-series of Wikipedia pageviews joined with TMDB metadata |

---

## Setup Guide

### Prerequisites

- Python 3.9+
- Snowflake account with a database created (`STREAMING_BREAKOUT_DB`)
- dbt Cloud account (free tier works)
- Fivetran account (for production deployment) — optional for local testing

---

### Step 1 — Clone & create virtual environment

```bash
git clone https://github.com/vivekaradshan/streaming-breakout-detection.git
cd streaming-breakout-detection

python3 -m venv .venv
source .venv/bin/activate
pip install fivetran-connector-sdk duckdb
```

---

### Step 2 — Configure each connector

Each connector has a `configuration.example.json`. Copy and fill in real values:

```bash
# TMDB — get Read Access Token from themoviedb.org → Settings → API
cp tmdb-connector/configuration.example.json tmdb-connector/configuration.json

# YouTube — get key from console.cloud.google.com → YouTube Data API v3
cp youtube-connector/configuration.example.json youtube-connector/configuration.json

# Wikipedia & Reddit — no API keys needed
cp wikipedia-connector/configuration.example.json wikipedia-connector/configuration.json
cp reddit-connector-noauth/configuration.example.json reddit-connector-noauth/configuration.json
```

---

### Step 3 — Test connectors locally

Each connector can be debugged locally against a DuckDB warehouse before deploying:

```bash
cd tmdb-connector
fivetran debug --configuration configuration.json

cd ../reddit-connector-noauth
fivetran debug --configuration configuration.json

cd ../wikipedia-connector
fivetran debug --configuration configuration.json

cd ../youtube-connector
fivetran debug --configuration configuration.json
```

Output lands in `*/files/warehouse.db` (DuckDB). Inspect with:

```bash
duckdb tmdb-connector/files/warehouse.db
```
```sql
SET search_path = tester;
SHOW TABLES;
SELECT * FROM tmdb_show_details LIMIT 5;
```

---

### Step 4 — Deploy connectors to Fivetran

Get your Fivetran API key from the Fivetran dashboard → Account Settings → API Keys.

```bash
# Deploy each connector (run from its directory)
cd tmdb-connector
fivetran deploy \
  --api-key <your-base64-fivetran-api-key> \
  --destination "Warehouse" \
  --connection tmdb_connector \
  --configuration configuration.json

cd ../reddit-connector-noauth
fivetran deploy \
  --api-key <your-base64-fivetran-api-key> \
  --destination "Warehouse" \
  --connection reddit_streaming_connector \
  --configuration configuration.json

cd ../wikipedia-connector
fivetran deploy \
  --api-key <your-base64-fivetran-api-key> \
  --destination "Warehouse" \
  --connection wikipedia_connector \
  --configuration configuration.json

cd ../youtube-connector
fivetran deploy \
  --api-key <your-base64-fivetran-api-key> \
  --destination "Warehouse" \
  --connection youtube_connector \
  --configuration configuration.json
```

Set each connector to sync every **15 minutes** in the Fivetran dashboard.

---

### Step 5 — Set up dbt Cloud

1. Create a project in [dbt Cloud](https://cloud.getdbt.com) connected to your Snowflake account
2. Point it at this GitHub repository, subdirectory: `dbt_project`
3. Download your dbt Cloud credentials file and place at `~/.dbt/dbt_cloud.yml`
4. From `dbt_project/`:

```bash
dbt compile   # verify models parse correctly
dbt run       # execute all models
dbt test      # run schema tests
```

Run specific layers:

```bash
dbt run --select silver.*          # silver layer only
dbt run --select gold.*            # gold layer only
dbt run --select show_momentum_score  # single model
```

---

### Step 6 — Query the results

```sql
-- Top breakout shows right now
SELECT SHOW_NAME, PRIMARY_PLATFORM, MOMENTUM_SCORE, IS_BREAKOUT, MOMENTUM_REASON
FROM STREAMING_BREAKOUT_DB.DBT_GOLD.SHOW_MOMENTUM_SCORE
WHERE IS_BREAKOUT = TRUE
ORDER BY MOMENTUM_SCORE DESC;

-- Sentiment by platform
SELECT * FROM STREAMING_BREAKOUT_DB.DBT_GOLD.SUBREDDIT_SENTIMENT_SUMMARY;

-- Wikipedia spike leaders
SELECT SHOW_NAME, WIKI_SPIKE_RATIO, WIKI_VIEWS_LATEST, MOMENTUM_SCORE
FROM STREAMING_BREAKOUT_DB.DBT_GOLD.SHOW_MOMENTUM_SCORE
ORDER BY WIKI_SPIKE_RATIO DESC NULLS LAST
LIMIT 20;
```

---

## Project Structure

```
streaming-breakout-detection/
├── reddit-connector-noauth/
│   ├── connector.py                 # Fivetran custom connector
│   └── configuration.example.json
├── tmdb-connector/
│   ├── connector.py
│   └── configuration.example.json
├── wikipedia-connector/
│   ├── connector.py
│   └── configuration.example.json
├── youtube-connector/
│   ├── connector.py
│   └── configuration.example.json
├── dbt_project/
│   ├── dbt_project.yml
│   ├── models/
│   │   ├── bronze/
│   │   │   └── sources.yml          # Source table definitions
│   │   ├── silver/
│   │   │   ├── stg_reddit_posts.sql
│   │   │   ├── stg_reddit_comments.sql
│   │   │   ├── stg_reddit_comments_sentiment.sql
│   │   │   ├── stg_tmdb_shows.sql
│   │   │   ├── stg_tmdb_providers.sql
│   │   │   ├── stg_wiki_pageviews.sql
│   │   │   └── stg_youtube_trailers.sql
│   │   └── gold/
│   │       ├── show_momentum_score.sql
│   │       ├── subreddit_sentiment_summary.sql
│   │       ├── platform_comparison.sql
│   │       └── weekly_trending_analysis.sql
│   └── models/schema.yml
├── exports/                         # CSV exports (gitignored)
├── .gitignore
└── README.md
```

---

## Sensitive Files (gitignored)

Never committed to git:

| File | Contains |
|---|---|
| `*/configuration.json` | API keys per connector |
| `~/.dbt/dbt_cloud.yml` | dbt Cloud auth token |
| `snowflake connection` | Fivetran API key + Snowflake credentials |
| `.env` | Environment variables |
| `*/files/` | Local DuckDB warehouse (debug output) |

---

## Metrics Reference

| Metric | Formula | Breakout Signal |
|---|---|---|
| `discussion_intensity` | `score × log(num_comments + 1)` | High community engagement |
| `spike_ratio` | `views / 7_day_avg` | > 3.0 = strong Wikipedia surge |
| `views_pct_change` | `(views - prev) / prev × 100` | > 100% = day-over-day surge |
| `engagement_per_1k` | `(likes + comments) × 1000 / views` | > 50 = high trailer engagement |
| `momentum_score` | Weighted composite (30/25/20/25) | > 75 = breakout candidate |

