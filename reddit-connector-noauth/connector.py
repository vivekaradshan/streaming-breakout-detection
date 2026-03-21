"""
Reddit Fivetran Custom Connector (No Auth Version)
Streaming Series Breakout Detection Pipeline - Phase 1

Uses Reddit's public .json endpoints — no API key, no OAuth,
no application approval needed. Just append .json to any Reddit URL.

Rate limit: ~10 requests/minute (vs 60 with OAuth).
Sufficient for 8 subreddits syncing every 15 minutes.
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

REQUEST_DELAY = 6

USER_AGENT = (
    "StreamBreakoutPipeline/1.0 "
    "(portfolio project; contact: your_email@example.com)"
)


# ============================================================
# HTTP HELPERS
# ============================================================

def reddit_get(url, params_dict=None):
    headers = {"User-Agent": USER_AGENT}

    for attempt in range(3):
        try:
            response = requests.get(
                url, headers=headers, params=params_dict, timeout=30
            )

            if response.status_code == 429:
                wait = int(response.headers.get("Retry-After", 60))
                log.warning(f"Rate limited. Waiting {wait}s (attempt {attempt+1}/3)")
                time.sleep(wait)
                continue

            if response.status_code == 403:
                log.severe("403 Forbidden - check User-Agent header")
                return {}

            response.raise_for_status()
            return response.json()

        except requests.exceptions.RequestException as e:
            log.warning(f"Request error: {str(e)} (attempt {attempt+1}/3)")
            time.sleep(10)

    log.severe(f"Failed after 3 attempts: {url}")
    return {}


# ============================================================
# SCHEMA DEFINITION
# ============================================================

def schema(configuration):
    """
    Define tables in Snowflake.

    IMPORTANT: In Fivetran SDK, schema() takes ONLY 'configuration'.
    Do NOT add 'state' as a second argument — that causes:
    "schema() missing 1 required positional argument: 'state'"
    """
    return [
        {
            "table": "reddit_posts",
            "primary_key": ["post_id"],
            "columns": {
                "post_id":         "STRING",
                "subreddit":       "STRING",
                "title":           "STRING",
                "selftext":        "STRING",
                "author":          "STRING",
                "score":           "INT",
                "upvote_ratio":    "FLOAT",
                "num_comments":    "INT",
                "created_utc":     "UTC_DATETIME",
                "url":             "STRING",
                "link_flair_text": "STRING",
                "is_self":         "BOOLEAN",
                "permalink":       "STRING",
                "snapshot_date":   "UTC_DATETIME"
            }
        },
        {
            "table": "reddit_comments",
            "primary_key": ["comment_id"],
            "columns": {
                "comment_id":    "STRING",
                "post_id":       "STRING",
                "subreddit":     "STRING",
                "author":        "STRING",
                "body":          "STRING",
                "score":         "INT",
                "created_utc":   "UTC_DATETIME",
                "parent_id":     "STRING",
                "depth":         "INT",
                "snapshot_date": "UTC_DATETIME"
            }
        }
    ]


# ============================================================
# DATA EXTRACTION
# ============================================================

def extract_posts(subreddit, state):
    now = datetime.now(timezone.utc).isoformat()
    state_key = f"last_post_utc_{subreddit}"
    last_utc = state.get(state_key, 0)
    posts_emitted = 0

    for sort_type in ["hot", "new"]:
        url = f"https://www.reddit.com/r/{subreddit}/{sort_type}.json"
        data = reddit_get(url, {"limit": 50, "raw_json": 1})
        time.sleep(REQUEST_DELAY)

        if not data:
            continue

        for child in data.get("data", {}).get("children", []):
            post = child.get("data", {})
            post_utc = post.get("created_utc", 0)

            if post_utc <= last_utc and sort_type == "new":
                continue

            row = {
                "post_id":         post.get("id", ""),
                "subreddit":       subreddit,
                "title":           post.get("title", "")[:1000],
                "selftext":        post.get("selftext", "")[:5000],
                "author":          post.get("author", "[deleted]"),
                "score":           post.get("score", 0),
                "upvote_ratio":    post.get("upvote_ratio", 0.0),
                "num_comments":    post.get("num_comments", 0),
                "created_utc":     datetime.fromtimestamp(
                                       post_utc, tz=timezone.utc
                                   ).isoformat(),
                "url":             post.get("url", "")[:500],
                "link_flair_text": post.get("link_flair_text") or "",
                "is_self":         post.get("is_self", True),
                "permalink":       post.get("permalink", ""),
                "snapshot_date":   now
            }
            yield op.upsert("reddit_posts", row)
            posts_emitted += 1

            if post_utc > last_utc:
                last_utc = post_utc

    state[state_key] = last_utc
    log.info(f"[r/{subreddit}] Emitted {posts_emitted} posts")


def extract_comments(subreddit):
    now = datetime.now(timezone.utc).isoformat()
    comments_emitted = 0

    url = f"https://www.reddit.com/r/{subreddit}/hot.json"
    data = reddit_get(url, {"limit": 5, "raw_json": 1})
    time.sleep(REQUEST_DELAY)

    if not data:
        return

    for child in data.get("data", {}).get("children", []):
        post_id = child.get("data", {}).get("id", "")
        if not post_id:
            continue

        comment_url = (
            f"https://www.reddit.com/r/{subreddit}"
            f"/comments/{post_id}.json"
        )
        comment_data = reddit_get(
            comment_url,
            {"limit": 50, "depth": 2, "sort": "top", "raw_json": 1}
        )
        time.sleep(REQUEST_DELAY)

        if not comment_data or not isinstance(comment_data, list):
            continue
        if len(comment_data) < 2:
            continue

        comments_listing = (
            comment_data[1].get("data", {}).get("children", [])
        )

        for comment_child in comments_listing:
            if comment_child.get("kind") != "t1":
                continue

            c = comment_child.get("data", {})
            body = c.get("body", "")
            if not body or body in ["[deleted]", "[removed]"]:
                continue

            row = {
                "comment_id":    c.get("id", ""),
                "post_id":       post_id,
                "subreddit":     subreddit,
                "author":        c.get("author", "[deleted]"),
                "body":          body[:5000],
                "score":         c.get("score", 0),
                "created_utc":   datetime.fromtimestamp(
                                     c.get("created_utc", 0),
                                     tz=timezone.utc
                                 ).isoformat(),
                "parent_id":     c.get("parent_id", ""),
                "depth":         c.get("depth", 0),
                "snapshot_date": now
            }
            yield op.upsert("reddit_comments", row)
            comments_emitted += 1

            replies = c.get("replies", "")
            if isinstance(replies, dict):
                for reply in replies.get("data", {}).get("children", []):
                    if reply.get("kind") != "t1":
                        continue
                    r = reply.get("data", {})
                    r_body = r.get("body", "")
                    if not r_body or r_body in ["[deleted]", "[removed]"]:
                        continue
                    row = {
                        "comment_id":    r.get("id", ""),
                        "post_id":       post_id,
                        "subreddit":     subreddit,
                        "author":        r.get("author", "[deleted]"),
                        "body":          r_body[:5000],
                        "score":         r.get("score", 0),
                        "created_utc":   datetime.fromtimestamp(
                                             r.get("created_utc", 0),
                                             tz=timezone.utc
                                         ).isoformat(),
                        "parent_id":     r.get("parent_id", ""),
                        "depth":         r.get("depth", 1),
                        "snapshot_date": now
                    }
                    yield op.upsert("reddit_comments", row)
                    comments_emitted += 1

    log.info(f"[r/{subreddit}] Emitted {comments_emitted} comments")


# ============================================================
# MAIN UPDATE FUNCTION
# ============================================================

def update(configuration, state):
    log.info("Starting Reddit sync (public .json endpoints)...")

    subreddits = [
        s.strip()
        for s in configuration.get(
            "subreddits",
            "television,netflix,hbomax,PrimeVideo,DisneyPlus,hulu,appletv,peacock"
        ).split(",")
    ]

    for subreddit in subreddits:
        log.info(f"Processing r/{subreddit}...")
        try:
            yield from extract_posts(subreddit, state)
            yield from extract_comments(subreddit)
            yield op.checkpoint(state)
        except Exception as e:
            log.severe(f"Error on r/{subreddit}: {str(e)}")
            continue

    log.info("Reddit sync complete.")


# ============================================================
# CONNECTOR DECLARATION
# ============================================================

connector = Connector(
    update=update,
    schema=schema
)

if __name__ == "__main__":
    connector.debug()