"""Neutral, deterministic test data. Only the test gateway sees credentials."""

import re
from dataclasses import dataclass
from hashlib import sha1, sha256
from urllib.parse import urlencode
from xml.etree import ElementTree as ET

TORRENT = "application/x-bittorrent"
NZB = "application/x-nzb"
MAGNET = "text/uri-list"
WEB = "1080p.WEB-DL.DDP5.1.H.264-EXAMPLE"
REMUX = "2160p.BluRay.REMUX.HDR10.HEVC.TrueHD.7.1-EXAMPLE"
NAMESPACES = {
    "torznab": "http://torznab.com/schemas/2015/feed",
    "newznab": "http://www.newznab.com/DTD/2010/feeds/attributes/",
}
CAPS = b"""<?xml version="1.0" encoding="UTF-8"?>
<caps>
  <server title="Prowlarr" />
  <limits default="50" max="100" />
  <searching>
    <search available="yes" supportedParams="q" />
    <tv-search available="yes" supportedParams="q,season,ep,imdbid,tvdbid,tmdbid" />
    <movie-search available="yes" supportedParams="q,imdbid,tmdbid" />
    <music-search available="no" supportedParams="q" />
    <audio-search available="no" supportedParams="q" />
    <book-search available="no" supportedParams="q" />
  </searching>
  <categories>
    <category id="2000" name="Movies" />
    <category id="5000" name="TV">
      <subcat id="5040" name="TV/HD" />
      <subcat id="5070" name="TV/Anime" />
    </category>
    <category id="102000" name="Movies" />
    <category id="105000" name="TV" />
    <category id="105040" name="TV/TV/HD" />
  </categories>
  <tags />
</caps>"""


def normalized_id(provider, value):
    v = str(value).lower()
    return v.removeprefix("tt") if provider == "imdb" else v


def words(text):
    return re.findall(r"[^\W_]+", text.casefold())


@dataclass(frozen=True)
class Media:
    domain: str
    title: str
    ids: dict
    season: int | None
    episode: int | None

    def matches(self, mode, ids, title, season, episode):
        if mode != "search" and (mode == "movie") != (self.domain == "movie"):
            return False
        if season is not None and self.season != season:
            return False
        if episode is not None and self.episode != episode:
            return False
        if title:
            return words(self.title) == words(title)
        return bool(ids) and all(self.ids.get(k) == normalized_id(k, v) for k, v in ids.items())

    def basename(self, rogue, pack):
        title = "Unrelated Sample" if rogue else self.title
        parts = [".".join(title.split())]
        if self.season is not None:
            parts.append(f"S{self.season:02}")
        if self.episode is not None and not pack:
            if self.season is not None:
                parts[-1] += f"E{self.episode:02}"
            else:
                parts.append(f"E{self.episode:02}")
        return ".".join(parts)


@dataclass(frozen=True)
class Release:
    guid: str
    title: str
    index: int
    category: int
    content_type: str
    payload: bytes
    topic: str
    high: bool
    rogue: bool

    @property
    def size(self):
        return (8 if self.high else 1) * 1024**3

    @property
    def suffix(self):
        return "nzb" if self.content_type == NZB else "torrent"

    def uri(self, base, key):
        if self.content_type == MAGNET:
            return self.payload.decode().strip()
        args = urlencode({"apikey": key, "link": self.guid, "file": self.title})
        return f"{base}/{self.index}/download?{args}"

    def rest(self, base, key):
        row = {
            "guid": self.guid,
            "title": self.title,
            "sortTitle": self.title.lower(),
            "size": self.size,
            "indexerId": self.index,
            "indexer": "Example " + ("Newznab" if self.index == 2 else "Torznab"),
            "files": 1,
            "grabs": 9,
            "publishDate": "2025-12-03T15:01:00Z",
            "indexerFlags": [],
            "protocol": "torrent" if self.index == 1 else "usenet",
            "categories": [{"id": self.category}, {"id": 100000 + self.category}],
        }
        if self.index == 1:
            row.update(infoHash=self.topic, seeders=14, leechers=2)
        field = "magnetUrl" if self.content_type == MAGNET else "downloadUrl"
        row[field] = self.uri(base, key)
        return row


def release(media, provider, index, high, rogue=False, pack=False):
    title = media.basename(rogue, pack) + "." + (REMUX if high else WEB)
    category = {"show": 5040, "movie": 2000, "anime": 5070}[media.domain]
    source = f"{provider}/{media.domain}/{index}/{title}"
    guid = sha256(source.encode()).hexdigest()[:32]
    if index == 2:
        # A valid, inert NZB with a single synthetic segment.
        payload = (
            f'<?xml version="1.0"?><nzb xmlns="http://www.newzbin.com/DTD/2003/nzb">'
            f'<file poster="test" date="1764774060" subject="fixture-{guid}">'
            "<groups><group>example.invalid</group></groups><segments>"
            f'<segment bytes="1" number="1">{guid}@example.invalid</segment>'
            "</segments></file></nzb>"
        ).encode()
        return Release(guid, title, index, category, NZB, payload, "", high, rogue)

    # One byte of local test content. The metainfo carries no trackers or peers.
    info = (
        b"d6:lengthi1e4:name32:"
        + guid.encode()
        + b"12:piece lengthi16384e6:pieces20:"
        + sha1(b"x").digest()
        + b"e"
    )
    topic = sha1(info).hexdigest()
    media_type = TORRENT if high else MAGNET
    document = b"d4:info" + info + b"e" if high else f"magnet:?xt=urn:btih:{topic}\r\n".encode()
    return Release(guid, title, index, category, media_type, document, topic, high, rogue)


def feed(provider, rows, base, key, offset, total):
    rss = ET.Element("rss", {"version": "1.0", "xmlns:" + provider: NAMESPACES[provider]})
    channel = ET.SubElement(rss, "channel")
    ET.SubElement(channel, "title").text = "Prowlarr"
    ET.SubElement(channel, provider + ":response", offset=str(offset), total=str(total))
    for row in rows:
        item = ET.SubElement(channel, "item")
        ET.SubElement(item, "title").text = row.title
        ET.SubElement(item, "guid", isPermaLink="false").text = row.guid
        ET.SubElement(item, "prowlarrindexer", id=str(row.index)).text = "Example"
        ET.SubElement(item, "pubDate").text = "Wed, 03 Dec 2025 15:01:00 +0000"
        ET.SubElement(item, "size").text = str(row.size)
        ET.SubElement(item, "category").text = str(row.category)
        attrs = {"files": 1, "category": row.category, "grabs": 9}
        if row.index == 1:
            attrs.update(infohash=row.topic, seeders=14, peers=16)
        if row.content_type == MAGNET:
            attrs["magneturl"] = row.uri(base, key)
        elif provider == "newznab" and not row.high:
            # Only a GUID, so the plugin must construct an authenticated t=get.
            attrs["guid"] = row.guid
        else:
            uri = row.uri(base, key)
            ET.SubElement(item, "link").text = uri
            ET.SubElement(item, "enclosure", url=uri, length=str(row.size), type=row.content_type)
        for name, value in attrs.items():
            ET.SubElement(item, provider + ":attr", name=name, value=str(value))
    return ET.tostring(rss, encoding="utf-8", xml_declaration=True)
