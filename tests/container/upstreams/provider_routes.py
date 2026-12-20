"""Provider-only protocol behavior. No external HTTP calls or mutable media data."""

import json
import re
from pathlib import Path

DATA = json.loads(Path(__file__).with_name("vectors.json").read_text())
ANIME_IDS = {114478, 782054}
TM_MISSING = {"success": False, "status_code": 34, "status_message": "Record not found."}


def number(q, key, default, low=0, high=5000):
    raw = q.get(key, str(default))
    if not re.fullmatch(r"[0-9]{1,6}", raw) or not low <= int(raw) <= high:
        raise ValueError("invalid numeric parameter")
    return int(raw)


def matches(query, tm_id):
    query = query.strip().lower()
    if query in {"mixed", "fixture", "all", "metadata", "test"}:
        return True
    if query in {"movie", "movies"}:
        return tm_id in DATA["catalog"]["movie"]
    if query in {"tv", "series", "show", "shows"}:
        return tm_id in DATA["catalog"]["tv"]
    if query == "anime":
        return tm_id in ANIME_IDS
    tokens = [str(tm_id), *DATA["aliases"][str(tm_id)]]
    return bool(query) and any(
        query in token.lower() or query in (token + suffix).lower()
        for token in tokens
        for suffix in (" (TMDB)", " (TVDB)")
    )


def paged(items, q, size=2):
    page = number(q, "page", 1, 1, 500)
    start = (page - 1) * size
    return {
        "page": page,
        "results": items[start : start + size],
        "total_pages": (len(items) + size - 1) // size,
        "total_results": len(items),
    }


def tmdb(path, q):
    lang = "tr" if q.get("language", "").lower().startswith("tr") else "en"
    rows = DATA["tmdb_search"][lang]
    if path == "configuration":
        return 200, DATA["tmdb_config"]
    if path in DATA["tmdb"]:
        detail = DATA["tmdb"][path][lang]
        if path == "tv/1399":
            detail = {
                **detail,
                "status": "Returning Series",
                "next_episode_to_air": {"air_date": "2032-01-02", "season_number": 2, "episode_number": 2},
            }
        return 200, detail
    if path in ("movie/1", "tv/1"):
        return 410, TM_MISSING

    if match := re.fullmatch(r"tv/1399/season/([012])", path):
        season = int(match[1])
        episodes = [e for e in DATA["tmdb_episodes"][lang] if e["season_number"] == season]
        return 200, {"season_number": season, "episodes": episodes}
    if path.startswith("find/"):
        source, value = q.get("external_source"), path.removeprefix("find/")
        if source not in {"imdb_id", "tvdb_id"}:
            raise ValueError("invalid source")
        result = {"tv_results": [], "movie_results": []}
        for item in rows:
            kind = item["media_type"]
            detail = DATA["tmdb"][f"{kind}/{item['id']}"][lang]
            external = detail["external_ids"].get(source)
            if external is not None and str(external) == value:
                result[kind + "_results"].append(item)
        return 200, result
    if match := re.fullmatch(r"search/(tv|movie|multi)", path):
        kind = match[1]
        text = q.get("query", "").strip().lower()
        if not text or q.get("include_adult", "false") != "false":
            raise ValueError("invalid search")
        year = q.get("first_air_date_year" if kind == "tv" else "year")
        if text == "mismatch":
            items = [item for item in rows if item["id"] in ANIME_IDS]
            items += [item for item in rows if kind != "multi" and item["media_type"] != kind][:1]
            items += [{"id": 81001, "media_type": "person"}]
            return 200, paged(items, q, 10)
        if text == "mixed":
            # Deliberately include a person, both domains and anime on page one.
            return 200, paged(
                [rows[0], rows[1], rows[-1], rows[-2], {"id": 81001, "media_type": "person"}, *rows[2:-2]],
                q,
                5,
            )
        items = [
            row
            for row in rows
            if (kind == "multi" or row["media_type"] == kind)
            and matches(text, row["id"])
            and (not year or (row.get("first_air_date") or row.get("release_date", "")).startswith(year))
        ]
        return 200, paged(items, q)

    catalog = re.fullmatch(r"trending/(tv|movie)/(?:day|week)", path) or re.fullmatch(
        r"(tv|movie)/popular", path
    )
    recommendations = re.fullmatch(r"(tv|movie)/([0-9]+)/recommendations", path)
    if catalog or recommendations:
        kind = (catalog or recommendations)[1]
        ids = DATA["catalog"][kind]
        if recommendations:
            seed = int(recommendations[2])
            if seed not in ids:
                return 404, TM_MISSING
            ids = [value for value in ids if value != seed][:2]
        items = [next(row for row in rows if row["id"] == n) for n in ids]
        return 200, paged(items, q, 1 if recommendations else 2)
    return 404, TM_MISSING


def envelope(data, **fields):
    return 200, {"status": "success", "data": data, **fields}


def tvdb_search(q):
    text = q.get("query", "").strip().lower()
    if not text or "page" in q:
        raise ValueError("use offset, not page")
    offset = number(q, "offset", 0, 0, 4999)
    size = number(q, "limit", 20, 1, 50)
    year, kind = q.get("year"), q.get("type")
    rows = DATA["tvdb_search"]
    if text == "mismatch":
        selected = [r for r in rows if kind and r["type"] != kind][:1] + [
            {"type": "person", "id": "person-1"}
        ]
    elif text == "mixed":
        selected = [*rows, {"type": "company", "id": "company-1"}]
    else:
        selected = [
            row
            for row, tm_id in zip(rows, (1399, 11, 103768), strict=True)
            if (not kind or row["type"] == kind)
            and (not year or row["year"] == year)
            and matches(text, tm_id)
        ]
    next_link = f"@BASE@/v4/search?offset={offset + size}" if offset + size < len(selected) else None
    return envelope(
        selected[offset : offset + size],
        links={"next": next_link, "total_items": len(selected), "page_size": size},
    )


def tvdb_episodes(path, key, language, q):
    if key not in DATA["tvdb"]:
        return 404, DATA["tvdb_missing"]
    if language and ("season" in q or not re.fullmatch(r"[a-z]{3}|pt|zhtw", language)):
        raise ValueError("unsupported translation request")
    page = number(q, "page", 0)
    if key == "series/454944":
        return envelope({"series": {"id": 454944, "episodes": None}, "episodes": None})
    # A well-formed locale without translations yields an empty successful page.
    rows = DATA["tvdb_episodes"].get(language or "eng", [])
    if "season" in q:
        season = number(q, "season", 0)
        rows = [e for e in rows if e["seasonNumber"] == season]
    if language:
        rows = rows[::-1]  # Translation order is independent of the default episode list.
    episodes = rows[page : page + 1]
    info = {"id": 121361, "originalLanguage": "eng"}
    if language == "tur" and page % 2:
        data = {"series": {**info, "episodes": episodes}, "episodes": None}
    elif language:
        data = {**info, "episodes": episodes}
    else:
        data = {"series": info, "episodes": episodes}
    next_link = f"@BASE@/v4/{path}?page={page + 1}" if page + 1 < len(rows) else None
    if next_link and "season" in q:
        next_link += "&season=" + q["season"]
    return envelope(data, links={"next": next_link, "total_items": len(rows), "page_size": 1})


def tvdb(path, q):
    if path == "languages":
        return envelope(
            [
                {"id": "eng", "shortCode": "en", "name": "English"},
                {"id": "tur", "shortCode": "tr", "name": "Turkish"},
                {"id": "jpn", "shortCode": "ja", "name": "Japanese"},
            ]
        )
    if path == "search":
        return tvdb_search(q)
    if path.startswith("search/remoteid/"):
        value = path.removeprefix("search/remoteid/")
        hits = []
        for key, row in DATA["tvdb"].items():
            if any(record["id"] == value for record in row["remoteIds"] or []):
                kind = "movie" if key.startswith("movies/") else "series"
                hits.append({kind: {"id": row["id"]}})
        return envelope(hits)
    if match := re.fullmatch(r"(series/[0-9]+)/episodes/default(?:/([a-z]+))?", path):
        return tvdb_episodes(path, match[1], match[2], q)
    if path.endswith("/extended"):
        key = path.removesuffix("/extended")
        if key in DATA["tvdb"]:
            return envelope(DATA["tvdb"][key])
        if key in ("series/1", "movies/1"):
            return 410, DATA["tvdb_missing"]
    return 404, DATA["tvdb_missing"]
