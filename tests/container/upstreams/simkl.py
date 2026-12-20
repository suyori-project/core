"""Simkl AUTH V1 and sync envelopes. Anime and television share the shows write key."""

from collections import defaultdict

from .state import PROVIDERS, Reply, newer, require


def episodes(payload):
    result = []
    for season in payload.get("seasons", []):
        for episode in season["episodes"]:
            result.append((int(season["number"]), int(episode["number"])))
    return result


def seasons(item, trakt=False):
    groups = defaultdict(list)
    for season, episode in item.episodes:
        data = {"number": episode}
        if trakt:
            data.update(plays=item.episode_plays.get((season, episode), 1), last_watched_at=item.listed_at)
        else:
            data.update(watched_at=item.listed_at)
        groups[season].append(data)
    return [{"number": number, "episodes": eps} for number, eps in sorted(groups.items())]


def row(domain, item):
    media = "movie" if domain == "movies" else "show"
    body = {
        media: {"ids": {"simkl": item.media_id, **item.aliases}},
        "status": item.status,
        "watched_episodes_count": item.progress,
        "added_to_watchlist_at": item.listed_at,
        "last_watched_at": item.listed_at if item.progress or item.status == "completed" else None,
        "user_rating": item.score or None,
        "user_rated_at": item.rated_at or None,
    }
    if domain != "movies":
        body["seasons"] = seasons(item)
    if domain == "anime":
        body["anime_type"] = "tv"
    return body


def list_items(state, profile, path, query):
    segments = path.strip("/").split("/")
    require(len(segments) in (3, 4) and segments[2] in PROVIDERS["simkl"])
    domain = segments[2]
    ratings = segments[1] == "ratings"
    status = segments[3] if len(segments) == 4 else None
    if domain != "movies":
        require(query.get("include_all_episodes") == "original")
        require(query.get("extended") == "full" and query.get("episode_watched_at") == "yes")
    since = query.get("date_from")
    items = state.rows["simkl", profile, domain].values()
    selected = [
        item
        for item in items
        if (not status or item.status == status)
        and newer(item.rated_at if ratings else item.listed_at, since)
    ]
    if not selected and since:
        return Reply(204)
    if not status and len(selected) > state.simkl_max_items:
        return Reply(400, {"error": "max_items"})
    return Reply(body={domain: [row(domain, item) for item in selected]} if selected else {})


def identify(state, profile, collection, ids):
    if "simkl" in ids:
        media_id = int(ids["simkl"])
        domain = "movies" if collection == "movies" else state.simkl_catalog.get(media_id, "shows")
        return domain, media_id
    domains = ["movies"] if collection == "movies" else ["anime", "shows"]
    for domain in domains:
        for item in state.rows["simkl", profile, domain].values():
            if any(str(item.aliases.get(k)) == str(v) for k, v in ids.items()):
                return domain, item.media_id
    return None


def mutate(state, profile, path, body):
    deleting = path.endswith("/remove")
    output = {"shows": 0, "movies": 0, "episodes": 0}
    missing = {"shows": [], "movies": [], "episodes": []}
    statuses = []
    require(body and set(body) <= {"shows", "movies"})
    for collection, items in body.items():
        require(len(items) <= 100)
        for payload in items:
            found = identify(state, profile, collection, payload["ids"])
            if not found:
                missing[collection].append({"ids": payload["ids"]})
                continue
            domain, media_id = found
            key = ("simkl", profile, domain)
            old = state.rows[key].get(media_id)
            fields = {}
            if path == "/sync/history/remove":
                output[collection] += int(state.remove(*key, media_id))
                continue
            if path == "/sync/ratings/remove":
                if not old or not old.score:
                    continue
                fields["score"] = 0
            elif path == "/sync/ratings":
                fields["score"] = int(payload["rating"])
            elif path == "/sync/add-to-list":
                fields["status"] = payload["to"]
            else:
                require(path == "/sync/history", 404)
                if domain == "movies":
                    fields.update(status="completed", progress=1)
                else:
                    added = episodes(payload)
                    require(added)
                    prior = set(old.episodes if old else ())
                    output["episodes"] += len(set(added) - prior)
                    fields["episodes"] = prior.union(added)
                    fields["status"] = payload.get("status", "watching")
                if "rating" in payload:
                    fields["score"] = int(payload["rating"])
            if domain == "movies":
                require(fields.get("status") not in ("hold", "watching"))
            item = state.edit(*key, media_id, **fields)
            output[collection] += 1
            if path == "/sync/history":
                media_type = {"shows": "tv", "movies": "movie", "anime": "anime"}[domain]
                statuses.append(
                    {
                        "request": {"type": collection[:-1], "ids": payload["ids"]},
                        "response": {"status": item.status, "simkl_type": media_type},
                    }
                )
    if statuses:
        output["statuses"] = statuses
    return Reply(200 if deleting else 201, {"deleted" if deleting else "added": output, "not_found": missing})


def simkl(state, profile, method, path, query, data):
    require(query.get("app-name") == "suyori" and query.get("app-version"))
    if path == "/users/settings" and method == "GET":
        return Reply(body={"user": {"name": profile}, "account": {"id": 1 if profile == "alice" else 2}})
    if path == "/sync/activities" and method == "GET":
        result = {
            "tv_shows" if d == "shows" else d: state.activity("simkl", profile, d) for d in PROVIDERS["simkl"]
        }
        result["all"] = max(section["all"] for section in result.values())
        return Reply(body=result)
    if method == "GET" and path.startswith(("/sync/all-items/", "/sync/ratings/")):
        return list_items(state, profile, path, query)
    require(method == "POST", 404)
    return mutate(state, profile, path, data)
