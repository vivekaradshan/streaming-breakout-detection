"""
YouTube Data API v3 Fivetran Custom Connector
Streaming Series Breakout Detection Pipeline - Phase 1

Searches for TV show trailers and official clips on YouTube,
pulls view counts, like counts, and comment counts.
A trailer suddenly getting 5M views in 3 days = breakout signal.

Setup: 
1. Go to console.cloud.google.com
2. Create a project (or use existing)
3. Go to APIs & Services > Library
4. Search "YouTube Data API v3" and enable it
5. Go to APIs & Services > Credentials
6. Click Create Credentials > API Key
7. Copy the key into configuration.json

Free quota: 10,000 units/day
- search.list = 100 units per call
- videos.list = 1 unit per call
- Budget: ~90 searches + ~500 video lookups per day
"""

import requests
import time
from datetime import datetime, timezone
from fivetran_connector_sdk import Connector
from fivetran_connector_sdk import Logging as log
from fivetran_connector_sdk import Operations as op


# ============================================================
# CONFIGURATION
# ============================================================

BASE_URL = "https://www.googleapis.com/youtube/v3"

# Shows to search for trailers — aligned with TMDB + Wikipedia lists
DEFAULT_SHOWS = [
    "ONE PIECE Netflix", "Squid Game", "Wednesday Netflix",
    "Stranger Things", "Bridgerton", "The Night Agent",
    "The Boys Amazon", "Fallout TV series", "Rings of Power",
    "Reacher Amazon", "House of the Dragon", "The Last of Us HBO",
    "The White Lotus", "The Penguin HBO", "Severance Apple TV",
    "Ted Lasso", "Silo Apple TV", "Andor Disney Plus",
    "Shogun FX", "Loki Disney Plus", "The Bear Hulu",
    "Baby Reindeer Netflix", "Scarpetta Peacock",
    "The Diplomat Netflix", "Slow Horses Apple TV",
    "Adolescence Netflix", "Foundation Apple TV",
    "Jujutsu Kaisen", "The Madison Yellowstone",
    "Monarch Legacy of Monsters",
]


# ============================================================
# API HELPERS
# ============================================================

def youtube_get(endpoint, api_key, params_dict):
    """Make a GET request to YouTube Data API v3."""
    params_dict["key"] = api_key
    url = f"{BASE_URL}/{endpoint}"

    for attempt in range(3):
        try:
            response = requests.get(url, params=params_dict, timeout=30)

            if response.status_code == 403:
                error_data = response.json()
                reason = error_data.get("error", {}).get("errors", [{}])[0].get("reason", "")
                if reason == "quotaExceeded":
                    log.severe("YouTube API quota exceeded for today!")
                    return {}
                log.warning(f"403 on {endpoint}: {reason}")
                return {}

            if response.status_code == 429:
                wait = 10
                log.warning(f"Rate limited. Waiting {wait}s")
                time.sleep(wait)
                continue

            response.raise_for_status()
            return response.json()

        except Exception as e:
            wait = 5 * (attempt + 1)
            log.warning(f"YouTube error: {e} — retry in {wait}s ({attempt+1}/3)")
            time.sleep(wait)

    return {}


def search_trailers(show_name, api_key):
    """
    Search YouTube for official trailers/clips for a TV show.
    Returns top 3 results to conserve quota.
    Cost: 100 units per search.list call.
    """
    data = youtube_get("search", api_key, {
        "part": "snippet",
        "q": f"{show_name} official trailer",
        "type": "video",
        "maxResults": 3,
        "order": "viewCount",
        "videoCategoryId": "24",  # Entertainment category
    })

    if not data or "items" not in data:
        return []

    video_ids = []
    for item in data["items"]:
        vid = item.get("id", {}).get("videoId")
        if vid:
            video_ids.append(vid)

    return video_ids


def get_video_stats(video_ids, api_key):
    """
    Get view count, like count, comment count for a batch of videos.
    Cost: 1 unit per videos.list call (can batch up to 50 IDs).
    """
    if not video_ids:
        return []

    data = youtube_get("videos", api_key, {
        "part": "snippet,statistics",
        "id": ",".join(video_ids),
    })

    if not data or "items" not in data:
        return []

    return data["items"]


# ============================================================
# SCHEMA DEFINITION
# ============================================================

def schema(configuration):
    """
    Two tables:
    - youtube_trailer_stats: View/like/comment counts per trailer video
    - youtube_search_results: Which videos were found for each show search
    """
    return [
        {
            "table": "youtube_trailer_stats",
            "primary_key": ["video_id", "snapshot_date"],
            "columns": {
                "video_id":       "STRING",
                "show_name":      "STRING",
                "title":          "STRING",
                "channel_title":  "STRING",
                "published_at":   "UTC_DATETIME",
                "view_count":     "LONG",
                "like_count":     "LONG",
                "comment_count":  "LONG",
                "snapshot_date":  "NAIVE_DATE"
            }
        },
        {
            "table": "youtube_search_results",
            "primary_key": ["video_id", "show_name"],
            "columns": {
                "video_id":       "STRING",
                "show_name":      "STRING",
                "title":          "STRING",
                "description":    "STRING",
                "channel_title":  "STRING",
                "published_at":   "UTC_DATETIME",
                "snapshot_date":  "UTC_DATETIME"
            }
        }
    ]


# ============================================================
# MAIN UPDATE FUNCTION (yield pattern)
# ============================================================

def update(configuration, state):
    """
    Sync flow:
    1. For each tracked show, search YouTube for trailers
    2. Batch-fetch video statistics (views, likes, comments)
    3. Upsert daily snapshots for time-series tracking

    Quota budget per sync (~30 shows):
    - 30 search calls × 100 units = 3,000 units
    - ~10 video.list calls × 1 unit = 10 units
    - Total: ~3,010 units out of 10,000/day
    - Safe for 3 syncs per day
    """
    api_key = configuration.get("youtube_api_key", "")
    if not api_key:
        raise ValueError("Missing youtube_api_key in configuration!")

    now = datetime.now(timezone.utc).isoformat()
    today = datetime.now(timezone.utc).strftime("%Y-%m-%d")

    # Build show list
    custom_shows_str = configuration.get("additional_shows", "")
    custom_shows = [s.strip() for s in custom_shows_str.split(",") if s.strip()]
    all_shows = DEFAULT_SHOWS + custom_shows

    log.info(f"Searching trailers for {len(all_shows)} shows...")

    # Collect all video IDs with their associated show names
    all_video_ids = []  # list of (video_id, show_name)
    search_count = 0

    for show_name in all_shows:
        video_ids = search_trailers(show_name, api_key)

        for vid in video_ids:
            all_video_ids.append((vid, show_name))

        search_count += 1
        time.sleep(1)  # Respectful delay

        if search_count % 10 == 0:
            log.info(f"  Searched {search_count}/{len(all_shows)} shows")

    log.info(f"Found {len(all_video_ids)} trailer videos")

    # Deduplicate video IDs (same video might appear for related searches)
    unique_ids = {}
    for vid, show in all_video_ids:
        if vid not in unique_ids:
            unique_ids[vid] = show

    # Batch fetch video stats (50 at a time)
    video_id_list = list(unique_ids.keys())
    stats_count = 0

    for batch_start in range(0, len(video_id_list), 50):
        batch = video_id_list[batch_start:batch_start + 50]
        videos = get_video_stats(batch, api_key)

        for video in videos:
            vid = video.get("id", "")
            snippet = video.get("snippet", {})
            stats = video.get("statistics", {})
            show_name = unique_ids.get(vid, "")

            # Upsert search result (metadata)
            yield op.upsert("youtube_search_results", {
                "video_id":      vid,
                "show_name":     show_name,
                "title":         snippet.get("title", "")[:500],
                "description":   (snippet.get("description", "") or "")[:1000],
                "channel_title": snippet.get("channelTitle", ""),
                "published_at":  snippet.get("publishedAt", ""),
                "snapshot_date": now
            })

            # Upsert daily stats snapshot (for time-series)
            yield op.upsert("youtube_trailer_stats", {
                "video_id":      vid,
                "show_name":     show_name,
                "title":         snippet.get("title", "")[:500],
                "channel_title": snippet.get("channelTitle", ""),
                "published_at":  snippet.get("publishedAt", ""),
                "view_count":    int(stats.get("viewCount", 0)),
                "like_count":    int(stats.get("likeCount", 0)),
                "comment_count": int(stats.get("commentCount", 0)),
                "snapshot_date": today
            })
            stats_count += 1

        time.sleep(1)

    log.info(f"Upserted stats for {stats_count} videos")

    state["last_sync"] = today
    yield op.checkpoint(state)
    log.info("YouTube sync complete.")


# ============================================================
# CONNECTOR DECLARATION
# ============================================================

connector = Connector(
    update=update,
    schema=schema
)

if __name__ == "__main__":
    connector.debug()