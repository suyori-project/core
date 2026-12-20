"""MyAnimeList v2 list, optional detail fields, PATCH and DELETE."""

import re
from urllib.parse import urlencode

from .state import Reply, require


def status(item, *, list_view=False):
    result = {
        "status": "watching" if item.status == "rewatching" else item.status,
        "score": item.score,
        "is_rewatching": item.status == "rewatching",
        "updated_at": item.updated,
        "num_times_rewatched": item.rewatch_count,
        "start_date": item.start_date,
        "finish_date": item.finish_date,
    }
    # Both spellings appear on one page in the official list example.
    progress_key = "num_watched_episodes" if list_view and item.media_id % 2 else "num_episodes_watched"
    result[progress_key] = item.progress
    if not list_view and item.notes is not None:
        result["comments"] = item.notes
    return result


def fields(query, prefix):
    selected = query.get("fields", "")
    require(selected.startswith(prefix + "{") and selected.endswith("}"))
    return set(selected[len(prefix) + 1 : -1].split(","))


def list_page(state, profile, query, origin):
    selected = fields(query, "list_status")
    index = selected == {"updated_at"}
    if not index:
        require({"start_date", "finish_date", "num_times_rewatched", "comments"} <= selected)
    require(query.get("nsfw") == "true" and query.get("sort") == "list_updated_at")
    limit, offset = int(query["limit"]), int(query["offset"])
    require(1 <= limit <= 1000 and offset >= 0)
    limit = min(limit, state.page_size)
    items = sorted(
        state.rows["mal", profile, "anime"].values(),
        key=lambda row: (row.updated, row.media_id),
        reverse=True,
    )
    data = []
    for item in items[offset : offset + limit]:
        info = {"updated_at": item.updated} if index else status(item, list_view=True)
        data.append({"node": {"id": item.media_id}, "list_status": info})
    paging = {}
    if offset + len(data) < len(items):
        params = {**query, "offset": offset + len(data)}
        paging["next"] = origin + "/mal/v2/users/@me/animelist?" + urlencode(params)
    return Reply(body={"data": data, "paging": paging})


def update(state, key, media_id, data):
    allowed = {"status", "is_rewatching", "num_watched_episodes", "num_times_rewatched", "score", "comments"}
    require(data and set(data) <= allowed)
    changes = {}
    if "status" in data:
        require(data["is_rewatching"] in ("true", "false"))
        changes["status"] = "rewatching" if data["is_rewatching"] == "true" else data["status"]
    for source, target in (
        ("num_watched_episodes", "progress"),
        ("num_times_rewatched", "rewatch_count"),
        ("score", "score"),
    ):
        if source in data:
            changes[target] = int(data[source])
    if "comments" in data:
        changes["notes"] = data["comments"]
    item = state.edit(*key, media_id, **changes)
    return Reply(body=status(item))


def mal(state, profile, method, path, query, data, origin):
    key = "mal", profile, "anime"
    if method == "GET" and path == "/v2/users/@me":
        return Reply(body={"name": profile, "id": 1 if profile == "alice" else 2})
    if method == "GET" and path == "/v2/users/@me/animelist":
        return list_page(state, profile, query, origin)
    route = re.fullmatch(r"/v2/anime/([1-9][0-9]*)(/my_list_status)?", path)
    require(route, 404)
    media_id = int(route[1])
    if method == "GET" and not route[2]:
        selected = fields(query, "my_list_status")
        require({"updated_at", "comments", "num_times_rewatched"} <= selected)
        item = state.rows[key].get(media_id)
        require(item, 404, "not_found")
        return Reply(body={"id": media_id, "my_list_status": status(item)})
    require(route[2], 404)
    if method == "PATCH":
        return update(state, key, media_id, data)
    require(method == "DELETE", 405)
    return Reply(200 if state.remove(*key, media_id) else 404)
