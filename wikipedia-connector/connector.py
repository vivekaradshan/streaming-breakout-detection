"""
Wikipedia Pageviews Fivetran Custom Connector
Streaming Series Breakout Detection Pipeline - Phase 1

Pulls daily pageview counts for TV show Wikipedia articles.
When a show breaks out, its Wikipedia page views spike dramatically.

No authentication required. Free. No rate limit concerns.
API docs: https://doc.wikimedia.org/generated-data-platform/aqs/analytics-api/

Show list: Uses a default set of popular shows + any additional
shows you add in configuration.json. Once TMDB connector is
deployed, the dbt Gold model joins these tables on wikipedia_title.
"""

import requests
import time
from datetime import datetime, timezone, timedelta
from fivetran_connector_sdk import Connector
from fivetran_connector_sdk import Logging as log
from fivetran_connector_sdk import Operations as op


# ============================================================
# DEFAULT SHOWS TO TRACK
# ============================================================
# Wikipedia article titles (underscores, case-sensitive).
# This list covers the top shows across all major platforms.
# The TMDB connector generates wikipedia_title for JOIN in dbt.

DEFAULT_SHOWS = [
    # Netflix
    "Squid_Game", "Wednesday_(TV_series)", "Stranger_Things",
    "ONE_PIECE_(TV_series)", "Black_Mirror",
    "Bridgerton", "The_Night_Agent", "3_Body_Problem_(TV_series)",
    # Prime Video
    "The_Boys_(TV_series)", "Fallout_(TV_series)",
    "The_Lord_of_the_Rings:_The_Rings_of_Power",
    "Reacher_(TV_series)", "Citadel_(TV_series)",
    # HBO / Max
    "House_of_the_Dragon", "The_Last_of_Us_(TV_series)",
    "The_White_Lotus", "The_Penguin_(TV_series)",
    "Game_of_Thrones",
    # Disney+
    "Andor_(TV_series)", "Shōgun_(2024_TV_series)",
    "Loki_(TV_series)", "Ahsoka_(TV_series)",
    # Apple TV+
    "Severance_(TV_series)", "Ted_Lasso",
    "Silo_(TV_series)", "The_Morning_Show_(TV_series)",
    "Foundation_(TV_series)",
    # Hulu / Peacock
    "The_Bear_(TV_series)", "Poker_Face_(TV_series)",
    # Breakout hits
    "Baby_Reindeer", "Scarpetta_(TV_series)",
    "Adolescence_(TV_series)", "The_Diplomat_(American_TV_series)",
]

BASE_URL = "https://wikimedia.org/api/rest_v1/metrics/pageviews"
USER_AGENT = "StreamBreakoutPipeline/1.0 (portfolio project)"


# ============================================================
# API HELPERS
# ============================================================

def get_article_pageviews(article_title, start_date, end_date):
    """Fetch daily pageview counts for a single Wikipedia article."""
    start_str = start_date.strftime("%Y%m%d")
    end_str = end_date.strftime("%Y%m%d")

    url = (
        f"{BASE_URL}/per-article/en.wikipedia.org"
        f"/all-access/user/{article_title}/daily/{start_str}/{end_str}"
    )
    headers = {"User-Agent": USER_AGENT, "Accept": "application/json"}

    for attempt in range(3):
        try:
            response = requests.get(url, headers=headers, timeout=30)
            if response.status_code == 404:
                log.warning(f"Article not found: {article_title}")
                return []
            response.raise_for_status()
            return response.json().get("items", [])
        except Exception as e:
            wait = 5 * (attempt + 1)
            log.warning(f"Error for {article_title}: {e} — retry in {wait}s ({attempt+1}/3)")
            time.sleep(wait)

    return []


def get_top_articles(date):
    """Fetch top 1000 most viewed articles for a given date."""
    url = (
        f"{BASE_URL}/top/en.wikipedia.org/all-access"
        f"/{date.year}/{date.month:02d}/{date.day:02d}"
    )
    headers = {"User-Agent": USER_AGENT, "Accept": "application/json"}

    for attempt in range(3):
        try:
            response = requests.get(url, headers=headers, timeout=30)
            if response.status_code == 404:
                return []
            response.raise_for_status()
            data = response.json()
            items = data.get("items", [])
            if items:
                return items[0].get("articles", [])
            return []
        except Exception as e:
            wait = 5 * (attempt + 1)
            log.warning(f"Top articles error: {e} — retry in {wait}s ({attempt+1}/3)")
            time.sleep(wait)

    return []


# ============================================================
# SCHEMA DEFINITION
# ============================================================

def schema(configuration):
    """
    Two tables:
    - wiki_pageviews: Daily pageview counts per tracked show
    - wiki_top_articles: TV shows appearing in daily top 1000
    """
    return [
        {
            "table": "wiki_pageviews",
            "primary_key": ["article_title", "view_date"],
            "columns": {
                "article_title": "STRING",
                "view_date":     "NAIVE_DATE",
                "views":         "INT",
                "project":       "STRING",
                "access":        "STRING",
                "agent":         "STRING",
                "snapshot_date": "UTC_DATETIME"
            }
        },
        {
            "table": "wiki_top_articles",
            "primary_key": ["article_title", "view_date"],
            "columns": {
                "article_title": "STRING",
                "view_date":     "NAIVE_DATE",
                "views":         "INT",
                "rank":          "INT",
                "snapshot_date": "UTC_DATETIME"
            }
        }
    ]


# ============================================================
# MAIN UPDATE FUNCTION (yield pattern)
# ============================================================

def update(configuration, state):
    """
    Sync flow:
    1. Pull daily pageviews for all tracked TV shows
    2. Pull top 1000 articles, filter for TV shows (discovery)
    3. Checkpoint
    """
    now = datetime.now(timezone.utc).isoformat()

    # ---- Determine date range ----
    last_sync = state.get("last_pageview_date", None)
    if last_sync:
        start_date = datetime.strptime(last_sync, "%Y%m%d").date() + timedelta(days=1)
    else:
        # First sync: pull last 30 days
        start_date = (datetime.now(timezone.utc) - timedelta(days=30)).date()

    # Wikimedia API has ~24h delay, end at 2 days ago
    end_date = (datetime.now(timezone.utc) - timedelta(days=2)).date()

    if start_date > end_date:
        log.info("No new dates to fetch.")
        yield op.checkpoint(state)
        return

    log.info(f"Fetching pageviews from {start_date} to {end_date}")

    # ---- Build show list ----
    custom_shows_str = configuration.get("additional_shows", "")
    custom_shows = [s.strip() for s in custom_shows_str.split(",") if s.strip()]
    all_shows = list(set(DEFAULT_SHOWS + custom_shows))

    # ---- 1. TRACKED SHOW PAGEVIEWS ----
    log.info(f"Step 1: Fetching pageviews for {len(all_shows)} shows...")
    rows_emitted = 0

    for i, article in enumerate(all_shows):
        items = get_article_pageviews(article, start_date, end_date)

        for item in items:
            ts = item.get("timestamp", "")
            if len(ts) >= 8:
                view_date = f"{ts[:4]}-{ts[4:6]}-{ts[6:8]}"
            else:
                continue

            yield op.upsert("wiki_pageviews", {
                "article_title": article.replace("_", " "),
                "view_date":     view_date,
                "views":         item.get("views", 0),
                "project":       item.get("project", "en.wikipedia"),
                "access":        item.get("access", "all-access"),
                "agent":         item.get("agent", "user"),
                "snapshot_date": now
            })
            rows_emitted += 1

        # Respectful delay
        time.sleep(0.5)

        if (i + 1) % 10 == 0:
            log.info(f"  Processed {i+1}/{len(all_shows)} shows ({rows_emitted} rows)")

    log.info(f"Pageviews: {rows_emitted} rows for {len(all_shows)} shows")
    state["last_pageview_date"] = end_date.strftime("%Y%m%d")
    yield op.checkpoint(state)

    # ---- 2. TOP ARTICLES (TV show discovery) ----
    log.info("Step 2: Top articles discovery...")
    last_top = state.get("last_top_date", None)
    if last_top:
        top_start = datetime.strptime(last_top, "%Y%m%d").date() + timedelta(days=1)
    else:
        top_start = (datetime.now(timezone.utc) - timedelta(days=7)).date()

    top_end = (datetime.now(timezone.utc) - timedelta(days=2)).date()

    tv_keywords = [
        "(TV series)", "(TV_series)", "(season", "(miniseries)",
        "(American TV series)", "(web series)", "(British TV series)"
    ]

    top_rows = 0
    current_date = top_start

    while current_date <= top_end:
        articles = get_top_articles(current_date)
        view_date_str = current_date.strftime("%Y-%m-%d")

        for article in articles:
            title = article.get("article", "")
            if any(kw in title for kw in tv_keywords):
                yield op.upsert("wiki_top_articles", {
                    "article_title": title.replace("_", " "),
                    "view_date":     view_date_str,
                    "views":         article.get("views", 0),
                    "rank":          article.get("rank", 0),
                    "snapshot_date": now
                })
                top_rows += 1

        current_date += timedelta(days=1)
        time.sleep(1)

    log.info(f"Top articles: {top_rows} TV show entries")
    state["last_top_date"] = top_end.strftime("%Y%m%d")
    yield op.checkpoint(state)

    log.info("Wikipedia sync complete.")


# ============================================================
# CONNECTOR DECLARATION
# ============================================================

connector = Connector(
    update=update,
    schema=schema
)

if __name__ == "__main__":
    connector.debug()