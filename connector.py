"""
Reddit Fivetran Custom Connector
Streaming Series Breakout Detection Pipeline - Phase 1

Pulls posts and comments from streaming-related subreddits,
with delta detection to stay within Fivetran free tier (500K MAR).
"""

import requests
import time
from datetime import datetime, timezone
from fivetran_connector_sdk import Connector
from fivetran_connector_sdk import Logging as log
from fivetran_connector_sdk import Operations as op


# ============================================================
# AUTHENTICATION
# ============================================================

def get_reddit_token(config):
    """
    Authenticate with Reddit OAuth2 using password grant.
    Returns an access token valid for 1 hour.
    """
    auth = requests.auth.HTTPBasicAuth(
        config["reddit_client_id"],
        config["reddit_client_secret"]
    )
    data = {
        "grant_type": "password",
        "username": config["reddit_username"],
        "password": config["reddit_password"]
    }
    headers = {
        "User-Agent": "StreamBreakout/1.0 (by /u/" + config["reddit_username"] + ")"
    }
    response = requests.post(
        "https://www.reddit.com/api/v1/access_token",
        auth=auth,
        data=data,
        headers=headers
    )
    response.raise_for_status()
    token_data = response.json()
    if "access_token" not in token_data:
        raise Exception(f"Reddit auth failed: {token_data}")
    log.info("Reddit OAuth token acquired successfully")
    return token_data["access_token"]


def reddit_get(token, endpoint, config, params_dict=None):
    """
    Make an authenticated GET request to Reddit OAuth API.
    Handles rate limiting with automatic retry.
    """
    headers = {
        "Authorization": f"bearer {token}",
        "User-Agent": "StreamBreakout/1.0 (by /u/" + config["reddit_username"] + ")"
    }
    url = f"https://oauth.reddit.com{endpoint}"
    response = requests.get(url, headers=headers, params=params_dict)

    # Handle rate limiting
    remaining = int(response.headers.get("x-ratelimit-remaining", 60))
    if remaining < 5:
        reset_seconds = int(float(response.headers.get("x-ratelimit-reset", 60)))
        log.warning(f"Rate limit low ({remaining} left). Sleeping {reset_seconds}s")
        time.sleep(reset_seconds)

    response.raise_for_status()
    return response.json()


# ============================================================
# SCHEMA DEFINITION
# ============================================================

def schema(configuration, state):
    """
    Define the tables this connector creates in Snowflake.
    Two tables: reddit_posts and reddit_comments.
    Primary keys ensure upsert (no duplicates).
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
# DATA EXTRACTION HELPERS
# ============================================================

def extract_posts(token, config, subreddit, state, params):
    """
    Pull hot + new posts from a subreddit.
    Uses state to track the last seen post timestamp
    for delta detection (only emit changed/new posts).
    """
    now = datetime.now(timezone.utc).isoformat()
    state_key = f"last_post_utc_{subreddit}"
    last_utc = state.get(state_key, 0)
    posts_emitted = 0

    for sort_type in ["hot", "new"]:
        data = reddit_get(
            token,
            f"/r/{subreddit}/{sort_type}",
            config,
            {"limit": 50}
        )

        for child in data.get("data", {}).get("children", []):
            post = child["data"]
            post_utc = post.get("created_utc", 0)

            # Delta detection: skip posts we have already seen
            # unless their score/comments may have changed (hot posts)
            if post_utc <= last_utc and sort_type == "new":
                continue

            row = {
                "post_id":         post["id"],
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
                "link_flair_text": post.get("link_flair_text", ""),
                "is_self":         post.get("is_self", True),
                "permalink":       post.get("permalink", ""),
                "snapshot_date":   now
            }
            params.upsert("reddit_posts", row)
            posts_emitted += 1

            # Track the newest post timestamp
            if post_utc > last_utc:
                last_utc = post_utc

    # Update state with latest timestamp for this subreddit
    state[state_key] = last_utc
    log.info(f"[{subreddit}] Emitted {posts_emitted} posts")
    return state


def extract_comments(token, config, subreddit, state, params):
    """
    Pull comments from the top 10 hot posts in a subreddit.
    Comments are the richest signal for Cortex sentiment analysis.
    Limits to top-level + 1 depth to control volume.
    """
    now = datetime.now(timezone.utc).isoformat()
    comments_emitted = 0

    # Get top 10 hot posts to extract comments from
    data = reddit_get(
        token,
        f"/r/{subreddit}/hot",
        config,
        {"limit": 10}
    )

    for child in data.get("data", {}).get("children", []):
        post_id = child["data"]["id"]

        # Fetch comments for this post
        comment_data = reddit_get(
            token,
            f"/r/{subreddit}/comments/{post_id}",
            config,
            {"limit": 50, "depth": 2, "sort": "top"}
        )

        # comment_data is a list: [post_listing, comments_listing]
        if len(comment_data) < 2:
            continue

        comments_listing = comment_data[1].get("data", {}).get("children", [])

        for comment_child in comments_listing:
            if comment_child.get("kind") != "t1":
                continue  # Skip "more" objects

            c = comment_child["data"]
            body = c.get("body", "")
            if not body or body == "[deleted]" or body == "[removed]":
                continue

            row = {
                "comment_id":    c["id"],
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
            params.upsert("reddit_comments", row)
            comments_emitted += 1

            # Also get replies (depth 1)
            replies = c.get("replies", "")
            if isinstance(replies, dict):
                for reply_child in replies.get("data", {}).get("children", []):
                    if reply_child.get("kind") != "t1":
                        continue
                    r = reply_child["data"]
                    r_body = r.get("body", "")
                    if not r_body or r_body in ["[deleted]", "[removed]"]:
                        continue
                    row = {
                        "comment_id":    r["id"],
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
                    params.upsert("reddit_comments", row)
                    comments_emitted += 1

    log.info(f"[{subreddit}] Emitted {comments_emitted} comments")
    return state


# ============================================================
# MAIN UPDATE FUNCTION
# ============================================================

def update(configuration, state, params):
    """
    Main sync function. Called by Fivetran on each scheduled run.
    Iterates through all configured subreddits, pulls posts
    and comments, checkpoints after each subreddit.
    """
    log.info("Starting Reddit sync...")

    # Authenticate
    token = get_reddit_token(configuration)

    # Parse subreddit list from config
    subreddits = [
        s.strip()
        for s in configuration.get("subreddits", "television").split(",")
    ]

    for subreddit in subreddits:
        log.info(f"Processing r/{subreddit}...")

        try:
            # Extract posts
            state = extract_posts(token, configuration, subreddit, state, params)

            # Extract comments from hot posts
            state = extract_comments(token, configuration, subreddit, state, params)

            # Checkpoint after each subreddit
            # This saves state so if the sync fails mid-way,
            # it resumes from the last completed subreddit
            params.checkpoint(state)

        except Exception as e:
            log.severe(f"Error processing r/{subreddit}: {str(e)}")
            # Continue with next subreddit instead of failing entire sync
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
