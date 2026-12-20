"""Loopback subtitle API for the independent provider plugin."""

import json
import struct
from urllib.parse import parse_qs, urlsplit

from metadata_stack import MetadataHandler

SELECTED = "SIGNAL.S01E01.Selected.VP9.Opus.webm"
REMOTE = "SIGNAL.S01E01.Selected.webm"
STAT = "SIGNAL.S01E01.Stat.VP9.Opus.webm"
OTHER = "SIGNAL.S01E01.Other.VP9.Opus.webm"
RELEASE = "Harbor Signal S01E01 VP9 Opus.webm"
CAPTION = b"1\n00:00:00,100 --> 00:00:03,800\nThe chosen version\n\n"


def moviehash(video):
    # Fixture checksum over the generated video's first and last 64 KiB.
    block = 65536
    assert len(video) >= 2 * block
    words = struct.iter_unpack("<Q", video[:block] + video[-block:])
    checksum = len(video) + sum(word for (word,) in words)
    return f"{checksum % (1 << 64):016x}"


class SubtitleAPI(MetadataHandler):
    def do_GET(self):
        url = urlsplit(self.path)
        if url.path == "/api/v1/infos/formats":
            return self.reply({"data": {"output_formats": ["srt", "ass"]}})
        if url.path == "/api/v1/subtitles":
            return self.subtitles(parse_qs(url.query, keep_blank_values=True))
        if url.path == "/selected.webm":
            self.send_response(200)
            self.send_header("Content-Type", "video/webm")
            self.send_header("Content-Length", str(len(self.server.video)))
            self.end_headers()
            return self.wfile.write(self.server.video)
        if url.path == "/cdn/selected.en.srt":
            if "Authorization" in self.headers or "Api-Key" in self.headers:
                return self.send_error(403)
            self.send_response(200)
            self.send_header("Content-Type", "text/plain")
            self.send_header("Content-Length", str(len(CAPTION)))
            self.end_headers()
            return self.wfile.write(CAPTION)
        super().do_GET()

    def do_POST(self):
        if self.path != "/api/v1/download":
            return super().do_POST()
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        if body != {"file_id": 987654}:
            return self.send_error(400)
        self.reply({"link": self.server.base + "/cdn/selected.en.srt", "file_name": "Selected.en.srt"})

    def subtitles(self, query):
        # Only record the kind of request. Unexpected fields, duplicate values,
        # paths, signed URLs or identities from another domain fail the check.
        queries = {
            "episode": {"tmdb_id": ["63056"]},
            "hash": {"tmdb_id": ["63056"], "moviehash": [self.server.moviehash]},
            "parent": {
                "parent_tmdb_id": ["1399"],
                "parent_imdb_id": ["944947"],
                "season_number": ["1"],
                "episode_number": ["1"],
            },
            "selected": {
                "query": [SELECTED.lower()],
                "type": ["episode"],
                "season_number": ["1"],
                "episode_number": ["1"],
            },
        }
        for key, title in [
            ("remote", REMOTE),
            ("stat", STAT),
            ("other", OTHER),
            ("title", "Harbor Signal (TVDB)"),
        ]:
            queries[key] = {**queries["selected"], "query": [title.lower()]}
        kind = next(
            (name for name, params in queries.items() if params | {"languages": ["en"]} == query), "invalid"
        )
        self.server.lookups.append(kind)
        if self.server.unavailable:
            return self.send_error(503)
        attributes = {
            "language": "en",
            "release": {"remote": REMOTE, "stat": STAT, "hash": STAT}.get(kind, SELECTED),
            "moviehash_match": kind == "hash",
            "files": [{"file_id": 987654, "cd_number": 1, "file_name": "Selected.en.srt"}],
        }
        data = (
            [{"id": "101", "type": "subtitle", "attributes": attributes}]
            if kind in {"selected", "remote", "stat", "hash", "title"}
            else []
        )
        self.reply({"page": 1, "total_pages": 1, "total_count": len(data), "data": data})
