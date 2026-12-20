"""Trakt v2 with append-only plays. A duplicate request actually adds another play."""

from math import ceil

from .simkl import episodes, seasons
from .state import PROVIDERS, Reply, require


def media(domain, item):
    detail = {"ids": {"trakt": item.media_id, **item.aliases}}
    if domain == "shows":
        detail["aired_episodes"] = item.progress + int(item.status != "completed")
    return detail


def collection(state, profile, path, query):
    _, section, domain = path.strip("/").split("/")
    require(domain in PROVIDERS["trakt"] and section in ("watched", "ratings", "watchlist"))
    if section == "watched" and domain == "shows":
        require("progress" in query.get("extended", "").split(","))
    rows = []
    items = state.rows["trakt", profile, domain]
    for item in sorted(items.values(), key=lambda e: e.media_id):
        kind = domain[:-1]
        entry = {kind: media(domain, item), "type": kind}
        if section == "watched" and item.plays:
            entry.update(
                plays=item.plays, last_watched_at=item.listed_at, last_updated_at=item.updated, reset_at=None
            )
            if domain == "shows":
                entry["seasons"] = seasons(item, trakt=True)
        elif section == "watchlist" and item.status == "plan_to_watch":
            entry.update(id=item.media_id + 100000, listed_at=item.listed_at)
        elif section == "ratings" and item.score:
            entry.update(rating=item.score, rated_at=item.rated_at)
        else:
            continue
        rows.append(entry)
    page = int(query["page"])
    limit = min(int(query["limit"]), state.page_size)
    require(page > 0 and limit > 0)
    start = (page - 1) * limit
    headers = {
        "X-Pagination-Page": str(page),
        "X-Pagination-Limit": str(limit),
        "X-Pagination-Page-Count": str(ceil(len(rows) / limit)),
        "X-Pagination-Item-Count": str(len(rows)),
    }
    return Reply(200, rows[start : start + limit], headers)


def empty_counts():
    return {"shows": 0, "movies": 0, "seasons": 0, "episodes": 0}


def append_history(state, key, media_id, old, payload, added):
    if key[2] == "movies":
        previous = old.plays if old else 0
        item = state.edit(*key, media_id, status="completed")
        item.plays = previous + 1
        added["movies"] += 1
        return
    requested = episodes(payload)
    require(requested)
    counts = dict(old.episode_plays if old else {})
    for coord in requested:
        counts[coord] = counts.get(coord, 0) + 1
    item = state.edit(*key, media_id, status="watching", episodes=counts)
    item.episode_plays, item.plays = counts, sum(counts.values())
    added["episodes"] += len(requested)


def remove_field(state, key, media_id, old, resource, deleted):
    if not old:
        return
    domain = key[2]
    if resource == "ratings" and old.score:
        deleted[domain] += 1
        state.edit(*key, media_id, score=0)
    elif resource == "watchlist" and old.status == "plan_to_watch":
        deleted[domain] += 1
        state.edit(*key, media_id, status="")
    elif resource == "history" and old.plays:
        deleted["episodes" if domain == "shows" else "movies"] += old.plays
        current = state.edit(*key, media_id, status="", episodes=[], progress=0)
        current.plays = 0
    updated = state.rows[key][media_id]
    if not updated.plays and not updated.score and updated.status != "plan_to_watch":
        state.remove(*key, media_id)


def mutate(state, profile, path, body):
    resource = path.split("/")[2]
    require(resource in ("ratings", "history", "watchlist"))
    deleting = path.endswith("/remove")
    require(path == f"/sync/{resource}" + ("/remove" if deleting else ""))
    require(body and set(body) <= {"shows", "movies"})
    counts, existing = empty_counts(), empty_counts()
    for domain, changes in body.items():
        key = "trakt", profile, domain
        for payload in changes:
            media_id = int(payload["ids"]["trakt"])
            old = state.rows[key].get(media_id)
            if deleting:
                remove_field(state, key, media_id, old, resource, counts)
            elif resource == "history":
                append_history(state, key, media_id, old, payload, counts)
            elif resource == "ratings":
                state.edit(*key, media_id, score=int(payload["rating"]))
                counts[domain] += 1
            elif old and old.status == "plan_to_watch":
                existing[domain] += 1
            else:
                state.edit(*key, media_id, status="plan_to_watch")
                counts[domain] += 1
    response = {
        "deleted" if deleting else "added": counts,
        "not_found": {name: [] for name in empty_counts()},
    }
    if resource == "watchlist" and not deleting:
        response["existing"] = existing
    if resource == "history" and not deleting:
        response["updated"] = existing
    return Reply(200 if deleting or resource == "history" else 201, response)


def trakt(state, profile, method, path, query, data):
    if method == "POST" and path.startswith("/sync/"):
        return mutate(state, profile, path, data)
    require(method == "GET", 404)
    if path == "/users/settings":
        return Reply(body={"user": {"username": profile, "ids": {"slug": profile}}})
    if path == "/sync/last_activities":
        movies, shows = (state.activity("trakt", profile, name) for name in ("movies", "shows"))
        return Reply(
            body={
                "all": max(movies["all"], shows["all"]),
                "movies": {"watched_at": movies["all"], "rated_at": movies.get("rated_at")},
                "episodes": {"watched_at": shows["all"]},
                "shows": {"watchlisted_at": shows["all"], "rated_at": shows.get("rated_at")},
            }
        )
    if path.startswith("/search/"):
        _, alias, value = path.strip("/").split("/")
        kind = query["type"]
        domain = kind + "s"
        items = state.rows["trakt", profile, domain].values()
        return Reply(
            body=[
                {"type": kind, kind: media(domain, item)}
                for item in items
                if str(item.aliases.get(alias)) == value
            ]
        )
    if path.startswith(("/movies/", "/shows/")):
        domain, slug = path.strip("/").split("/")
        for item in state.rows["trakt", profile, domain].values():
            if item.aliases.get("slug") == slug:
                return Reply(body=media(domain, item))
        return Reply(404)
    require(path.startswith("/sync/"), 404)
    return collection(state, profile, path, query)
