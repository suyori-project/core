"""Mutable, per-account state for the loopback tracker tests only."""

from collections import Counter, defaultdict
from dataclasses import asdict, dataclass, field, replace
from datetime import UTC, datetime, timedelta
from threading import RLock

PROVIDERS = {"simkl": ("anime", "shows", "movies"), "trakt": ("shows", "movies"), "mal": ("anime",)}
PROFILES = ("alice", "bob")
STATUSES = {
    "simkl": {"watching", "completed", "plantowatch", "hold", "dropped"},
    "trakt": {"", "watching", "completed", "plan_to_watch"},
    "mal": {"watching", "rewatching", "completed", "plan_to_watch", "on_hold", "dropped"},
}


class Reject(Exception):
    def __init__(self, status=400, reason="invalid_request"):
        super().__init__(reason)
        self.status, self.reason = status, reason


def require(ok, status=400, reason="invalid_request"):
    if not ok:
        raise Reject(status, reason)


@dataclass
class Reply:
    status: int = 200
    body: object = None
    headers: dict = field(default_factory=dict)


@dataclass
class Item:
    media_id: int
    status: str
    score: int = 0
    progress: int = 0
    episodes: tuple = ()
    rewatch_count: int = 0
    notes: str | None = ""
    start_date: str | None = None
    finish_date: str | None = None
    aliases: dict = field(default_factory=dict)
    plays: int = 0
    episode_plays: dict = field(default_factory=dict)
    updated: str = ""
    listed_at: str = ""
    rated_at: str = ""


def now():
    return datetime.now(UTC)


def iso(stamp):
    return stamp.isoformat(timespec="milliseconds").replace("+00:00", "Z")


def newer(stamp, since):
    return bool(stamp) and (not since or datetime.fromisoformat(stamp) > datetime.fromisoformat(since))


def normalize_domain(domain):
    return {"show": "shows", "movie": "movies"}.get(domain, domain)


class Catalog:
    def __init__(self, page_size=2):
        require(1 <= page_size <= 250)
        self.lock = RLock()
        self.page_size = page_size
        self.rows = defaultdict(dict)
        self.changes = defaultdict(dict)
        self.simkl_catalog = {}
        self.clock = now() - timedelta(seconds=1)
        self.origin = iso(self.clock)
        self.requests, self.responses = Counter(), Counter()
        self.faults = []

    def tick(self):
        self.clock = max(now(), self.clock + timedelta(milliseconds=1))
        return iso(self.clock)

    def register_simkl(self, domain, media_id):
        """An anime shares the shows write envelope. The provider knows its catalog type."""
        domain = normalize_domain(domain)
        with self.lock:
            require(domain in ("shows", "anime"))
            require(self.simkl_catalog.get(media_id, domain) == domain)
            self.simkl_catalog[media_id] = domain

    def collection(self, provider, profile, domain):
        key = provider, profile, normalize_domain(domain)
        require(profile in PROFILES and key[2] in PROVIDERS.get(provider, ()))
        return key

    def activity(self, provider, profile, domain):
        change = self.changes[self.collection(provider, profile, domain)]
        return {"all": self.origin, **change}

    def _mark(self, key, event, when):
        self.changes[key].update({"all": when, event: when})

    def edit(self, provider, profile, domain, media_id, **fields):
        """Remote edit. Scores are 1–10. Zero removes a rating. Episodes are (season, number)."""
        with self.lock:
            key = self.collection(provider, profile, domain)
            domain = key[2]
            media_id = int(media_id)
            require(media_id > 0)
            allowed = {
                "status",
                "score",
                "progress",
                "episodes",
                "rewatch_count",
                "notes",
                "start_date",
                "finish_date",
                "aliases",
            }
            require(set(fields) <= allowed)
            previous = self.rows[key].get(media_id)
            default = {"simkl": "plantowatch", "mal": "plan_to_watch", "trakt": ""}[provider]
            item = previous or Item(media_id, default)
            if "episodes" in fields:
                coords = tuple(sorted({(int(s), int(n)) for s, n in fields["episodes"]}))
                require(all(s >= 0 and n > 0 for s, n in coords))
                fields["episodes"] = coords
                fields.setdefault("progress", sum(s > 0 for s, _ in coords))
            if "aliases" in fields:
                fields["aliases"] = dict(fields["aliases"])
            item = replace(item, **fields)
            require(item.status in STATUSES[provider])
            require(0 <= item.score <= 10 and item.progress >= 0 and item.rewatch_count >= 0)
            if provider == "simkl" and domain != "movies":
                self.register_simkl(domain, media_id)
            if provider == "trakt":
                if "episodes" in fields:
                    item.episode_plays = {pair: item.episode_plays.get(pair, 1) for pair in item.episodes}
                    item.plays = sum(item.episode_plays.values())
                    if item.plays and not item.status:
                        item.status = "watching"
                if domain == "movies" and item.status == "completed":
                    item.plays, item.progress = max(1, item.plays), 1
            item.updated = self.tick()
            if previous is None or set(fields) - {"score"}:
                item.listed_at = item.updated
                event = item.status if provider == "simkl" else "watched_at"
                self._mark(key, event, item.updated)
            if "score" in fields:
                item.rated_at = item.updated
                self._mark(key, "rated_at", item.updated)
            self.rows[key][media_id] = item
            return item

    def remove(self, provider, profile, domain, media_id):
        with self.lock:
            key = self.collection(provider, profile, domain)
            if self.rows[key].pop(int(media_id), None) is None:
                return False
            stamp = self.tick()
            self._mark(key, "removed_from_list", stamp)
            self._mark(key, "watched_at", stamp)
            return True

    def item(self, provider, profile, domain, media_id):
        with self.lock:
            item = self.rows[self.collection(provider, profile, domain)].get(int(media_id))
            if not item:
                return None
            result = asdict(item)
            result["episode_plays"] = {f"{s}x{n}": v for (s, n), v in item.episode_plays.items()}
            return result

    def fail_next(self, provider, path, status, *, profile=None, method=None, count=1, retry_after=2):
        """Queue failures for a provider-relative endpoint. Triggers before mutations."""
        with self.lock:
            require(provider in PROVIDERS and path.startswith("/") and "?" not in path)
            require(status in (429, 503) and count > 0 and retry_after >= 0)
            require(profile in (None, "anonymous", *PROFILES))
            self.faults.append([provider, path, status, profile, method, count, retry_after])

    def consume_fault(self, provider, profile, method, path):
        for fault in self.faults:
            name, route, status, user, verb, _, wait = fault
            if name == provider and route == path and user in (None, profile) and verb in (None, method):
                fault[5] -= 1
                if not fault[5]:
                    self.faults.remove(fault)
                reason = "rate_limited" if status == 429 else "unavailable"
                return Reply(status, {"error": reason}, {"Retry-After": str(wait)})
        return None

    def count(self, provider, method=None, path=None, profile=None):
        with self.lock:
            return sum(
                n
                for (p, u, m, route), n in self.requests.items()
                if provider == p and method in (None, m) and path in (None, route) and profile in (None, u)
            )
