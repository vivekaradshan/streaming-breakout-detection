"""TMDB Connector - Lean version (trending + platform only)"""
import requests, time
from datetime import datetime, timezone
from fivetran_connector_sdk import Connector
from fivetran_connector_sdk import Logging as log
from fivetran_connector_sdk import Operations as op

BASE_URL = "https://api.themoviedb.org/3"
PLATFORM_IDS = {"Netflix":213,"Amazon Prime Video":1024,"Disney Plus":2739,
    "HBO Max":3186,"Hulu":453,"Apple TV Plus":2552,"Peacock":3353}
WATCH_PROVIDER_IDS = {8:"Netflix",9:"Amazon Prime Video",337:"Disney Plus",
    384:"HBO Max",15:"Hulu",350:"Apple TV Plus",386:"Peacock",531:"Paramount Plus"}

def tmdb_get(endpoint, api_key, params_dict=None):
    url = f"{BASE_URL}{endpoint}"
    headers = {"Authorization": f"Bearer {api_key}", "accept": "application/json"}
    for attempt in range(3):
        try:
            session = requests.Session()
            r = session.get(url, headers=headers, params=params_dict, timeout=30)
            session.close()
            if r.status_code == 429:
                time.sleep(int(r.headers.get("Retry-After", 10)))
                continue
            r.raise_for_status()
            return r.json()
        except Exception as e:
            wait = 10 * (attempt + 1)
            log.warning(f"{endpoint}: {type(e).__name__} — retry in {wait}s ({attempt+1}/3)")
            time.sleep(wait)
    log.severe(f"Failed: {endpoint}")
    return {}

def schema(configuration):
    return [
        {"table":"tmdb_trending_shows","primary_key":["tmdb_id","snapshot_date"],
         "columns":{"tmdb_id":"INT","name":"STRING","original_name":"STRING",
            "overview":"STRING","first_air_date":"STRING","popularity":"FLOAT",
            "vote_average":"FLOAT","vote_count":"INT","origin_country":"STRING",
            "original_language":"STRING","trending_rank":"INT","snapshot_date":"NAIVE_DATE"}},
        {"table":"tmdb_show_details","primary_key":["tmdb_id"],
         "columns":{"tmdb_id":"INT","name":"STRING","status":"STRING","type":"STRING",
            "genres":"STRING","number_of_seasons":"INT","number_of_episodes":"INT",
            "networks":"STRING","homepage":"STRING","in_production":"BOOLEAN",
            "last_air_date":"STRING","vote_average":"FLOAT","popularity":"FLOAT",
            "tagline":"STRING","wikipedia_title":"STRING","snapshot_date":"UTC_DATETIME"}},
        {"table":"tmdb_watch_providers","primary_key":["tmdb_id","provider_name","provider_type"],
         "columns":{"tmdb_id":"INT","show_name":"STRING","provider_name":"STRING",
            "provider_type":"STRING","country":"STRING","snapshot_date":"UTC_DATETIME"}}
    ]

def update(configuration, state):
    api_key = configuration.get("tmdb_api_key", "")
    if not api_key:
        raise ValueError("Missing tmdb_api_key!")
    now = datetime.now(timezone.utc).isoformat()
    today = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    seen_ids = set()

    # ---- 1. TRENDING ----
    log.info("Step 1: Trending shows...")
    for page in range(1, 4):
        data = tmdb_get("/trending/tv/week", api_key, {"page": page})
        if not data or "results" not in data:
            break
        for rank, show in enumerate(data["results"], start=(page-1)*20+1):
            tmdb_id = show.get("id")
            if not tmdb_id or tmdb_id in seen_ids:
                continue
            seen_ids.add(tmdb_id)
            yield op.upsert("tmdb_trending_shows", {
                "tmdb_id":tmdb_id, "name":show.get("name",""),
                "original_name":show.get("original_name",""),
                "overview":(show.get("overview","") or "")[:2000],
                "first_air_date":show.get("first_air_date",""),
                "popularity":show.get("popularity",0.0),
                "vote_average":show.get("vote_average",0.0),
                "vote_count":show.get("vote_count",0),
                "origin_country":",".join(show.get("origin_country",[])),
                "original_language":show.get("original_language",""),
                "trending_rank":rank, "snapshot_date":today})
        log.info(f"  Page {page}: {len(data.get('results',[]))} shows")
        time.sleep(3)
    log.info(f"Trending: {len(seen_ids)} shows")
    yield op.checkpoint(state)

    # ---- 2. PLATFORM DISCOVERY ----
    log.info("Step 2: Platform discovery...")
    for name, nid in PLATFORM_IDS.items():
        data = tmdb_get("/discover/tv", api_key, {"with_networks":nid,"sort_by":"popularity.desc","page":1})
        if data and "results" in data:
            for show in data["results"][:20]:
                if show.get("id"):
                    seen_ids.add(show["id"])
        log.info(f"  {name}: done")
        time.sleep(3)
    log.info(f"Total unique: {len(seen_ids)} shows")
    yield op.checkpoint(state)

    # ---- 3. ENRICH (details + providers) ----
    log.info(f"Step 3: Enriching {len(seen_ids)} shows...")
    done = 0
    for tmdb_id in seen_ids:
        show_name = ""
        detail = tmdb_get(f"/tv/{tmdb_id}", api_key)
        time.sleep(3)
        if detail and detail.get("id"):
            show_name = detail.get("name","")
            yield op.upsert("tmdb_show_details", {
                "tmdb_id":detail["id"], "name":show_name,
                "status":detail.get("status",""), "type":detail.get("type",""),
                "genres":", ".join(g.get("name","") for g in detail.get("genres",[])),
                "number_of_seasons":detail.get("number_of_seasons",0),
                "number_of_episodes":detail.get("number_of_episodes",0),
                "networks":", ".join(n.get("name","") for n in detail.get("networks",[])),
                "homepage":detail.get("homepage",""),
                "in_production":detail.get("in_production",False),
                "last_air_date":detail.get("last_air_date",""),
                "vote_average":detail.get("vote_average",0.0),
                "popularity":detail.get("popularity",0.0),
                "tagline":(detail.get("tagline","") or "")[:500],
                "wikipedia_title":show_name.replace(" ","_")+"_(TV_series)",
                "snapshot_date":now})

        providers = tmdb_get(f"/tv/{tmdb_id}/watch/providers", api_key)
        time.sleep(3)
        if providers and "results" in providers:
            us = providers["results"].get("US",{})
            for ptype in ["flatrate","free","ads"]:
                for p in us.get(ptype,[]):
                    pid = p.get("provider_id")
                    yield op.upsert("tmdb_watch_providers", {
                        "tmdb_id":tmdb_id, "show_name":show_name,
                        "provider_name":WATCH_PROVIDER_IDS.get(pid,p.get("provider_name",f"Unknown ({pid})")),
                        "provider_type":ptype, "country":"US", "snapshot_date":now})

        done += 1
        if done % 25 == 0:
            log.info(f"  Enriched {done}/{len(seen_ids)}...")
            yield op.checkpoint(state)

    log.info(f"Enriched {done} shows")
    state["last_sync"] = today
    yield op.checkpoint(state)
    log.info("TMDB sync complete.")

connector = Connector(update=update, schema=schema)
if __name__ == "__main__":
    connector.debug()
