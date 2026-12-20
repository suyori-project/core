"""Translate ID-first search requests into deterministic fixture rows."""

import re
from dataclasses import dataclass

from .index_rows import release

TOKEN = re.compile(r"\{(ImdbId|TmdbId|TvdbId|Season|Episode):([^{} ]+)\}", re.IGNORECASE)
NUMBERS = re.compile(r"(?i)\s+(?:S(\d+))?(?:E(\d+))?$")


def one(query, key, default=""):
    if len(query.get(key, [])) > 1:
        raise ValueError("multiple values")
    return query.get(key, [default])[0]


def positive(value, allow_zero=False):
    if value in (None, ""):
        return None
    value = int(value)
    if value < int(not allow_zero):
        raise ValueError("out of range")
    return value


@dataclass
class Search:
    mode: str
    ids: dict
    title: str
    season: int | None
    episode: int | None
    indices: list
    categories: list
    offset: int
    limit: int

    def rows(self, provider, media, include_rogue):
        for record in media:
            if not record.matches(self.mode, self.ids, self.title, self.season, self.episode):
                continue
            pack = self.season is not None and self.episode is None
            result = []
            for idx in self.indices:
                variants = [(False, False), (True, False)]
                if include_rogue:
                    variants.append((True, True))
                for high, wrong in variants:
                    row = release(record, provider, idx, high, wrong, pack)
                    if self.categories and not any(
                        c in self.categories
                        for c in [row.category, row.category // 1000 * 1000, row.category + 100000]
                    ):
                        continue
                    result.append(row)
            return result
        return []


def parse_search(provider, args):
    if provider == "prowlarr":
        mode = one(args, "type")
        raw = one(args, "query")
        names = TOKEN.findall(raw)
        parts = {k.lower(): v for k, v in names}
        if len(names) != len(parts):
            raise ValueError("repeated token")
        title = TOKEN.sub("", raw).strip()
        season = parts.pop("season", "")
        episode = parts.pop("episode", "")
        indices = [int(n) for n in args.get("indexerIds", ("1", "2")) if n in ("1", "2")]
    else:
        mode = one(args, "t")
        title = one(args, "q").strip()
        parts = {k: one(args, k) for k in args if k.endswith("id")}
        season, episode = one(args, "season"), one(args, "ep")
        indices = [1 if provider == "torznab" else 2]
        if suffix := NUMBERS.search(title):
            season = season or suffix.group(1)
            episode = episode or suffix.group(2)
            title = title[: suffix.start()]
    ids = {k.removesuffix("id"): v for k, v in parts.items()}
    if mode not in {"movie", "tvsearch", "search"} or not ids.keys() <= {"imdb", "tmdb", "tvdb"}:
        raise ValueError("unsupported query")
    if bool(ids) == bool(title) or any(c in title for c in "{}"):
        raise ValueError("expected IDs or title")
    cats = [int(c) for c in one(args, "cat").split(",") if c]
    return Search(
        mode,
        ids,
        title,
        positive(season, True),
        positive(episode),
        indices,
        cats,
        positive(one(args, "offset", "0"), True),
        positive(one(args, "limit", "50")),
    )
