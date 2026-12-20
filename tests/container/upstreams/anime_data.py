"""Synthetic Anime records for GraphQL and HTTP XML integrations."""

import datetime
import json
from pathlib import Path
from xml.etree import ElementTree as XML

HERE = Path(__file__).resolve().parent
WORKS = json.loads((HERE / "anime-records.json").read_text())
ANILIST = {row["anilist"]: row for row in WORKS}
ANIDB = {row["anidb"]: row for row in WORKS}


def date(row, index):
    if row["anilist"] == 109:
        return datetime.date(2032, 1, 2)
    return datetime.date(row["year"], 4, 15) + datetime.timedelta(weeks=index)


def fuzzy(day):
    return {"year": day.year, "month": day.month, "day": day.day}


def media(row, origin):
    aid = row["anilist"]
    art = f"{origin}/metadata/art/anilist/{aid}"
    return {
        "id": aid,
        "idMal": row["mal"],
        "format": row["format"],
        "status": "NOT_YET_RELEASED" if aid == 109 else "FINISHED",
        "nextAiringEpisode": (
            {
                "episode": 1,
                "airingAt": int(datetime.datetime(2032, 1, 2, 3, 4, 5, tzinfo=datetime.UTC).timestamp()),
            }
            if aid == 109
            else None
        ),
        "title": {"english": row["title"], "romaji": row["romaji"], "native": row["native"]},
        "description": row["synopsis"],
        "seasonYear": date(row, 0).year,
        "startDate": fuzzy(date(row, 0)),
        "endDate": None if aid == 109 else fuzzy(date(row, len(row["episodes"]) - 1)),
        "episodes": len(row["episodes"]),
        "duration": row["duration"],
        "genres": ["Adventure"],
        "tags": [
            {"name": "Seafaring", "isMediaSpoiler": False},
            {"name": "Lost map", "isMediaSpoiler": True},
        ],
        "studios": {"nodes": [{"name": "Saltwater Studio", "isAnimationStudio": True}]},
        "averageScore": 81,
        "coverImage": {"extraLarge": art + "-poster.svg"},
        "bannerImage": art + "-banner.svg",
        "isAdult": False,
        "relations": {
            "edges": [
                {"relationType": kind, "node": {"type": "ANIME", "id": target}}
                for kind, target in row["edges"]
            ]
        },
    }


def episodes(row, origin, args):
    page = args["page"]
    assert args["perPage"] == 50
    # A short, nonterminal page forces the plugin to consult pageInfo.
    offset = (page - 1) * 6
    data = row["episodes"]
    nodes, streams = [], []
    for n, (title, _) in enumerate(data, 1):
        day = date(row, n - 1)
        stamp = int(datetime.datetime.combine(day, datetime.time(), datetime.UTC).timestamp())
        nodes.append({"episode": n, "airingAt": stamp})
        streams.append(
            {
                "title": f"Episode {n} - {title}",
                "thumbnail": f"{origin}/metadata/art/anilist/{row['anilist']}-episode-{n}.svg",
            }
        )
    return {
        "id": row["anilist"],
        "episodes": len(data),
        "duration": row["duration"],
        "airingSchedule": {
            "pageInfo": {"currentPage": page, "hasNextPage": offset + 6 < len(data)},
            "nodes": nodes[offset : offset + 6],
        },
        "streamingEpisodes": streams,
    }


def graphql(operation, args, origin):
    if operation == "HealthPing":
        return {"__typename": "Query"}
    if operation in ("GetAnimeMedia", "AnimeEpisodes"):
        field = "anilist" if "id" in args else "mal"
        value = args.get("id", args.get("idMal"))
        row = next((r for r in WORKS if r[field] == value), None)
        if not row:
            return {"Media": None}
        item = media(row, origin) if operation == "GetAnimeMedia" else episodes(row, origin, args)
        return {"Media": item}
    if operation == "SearchAnime":
        search = args["search"].lower()
        rows = [
            r
            for r in WORKS
            if search in r["title"].lower() and ("seasonYear" not in args or args["seasonYear"] == r["year"])
        ]
    elif operation in ("BatchAnimeById", "BatchAnimeByMalId"):
        assert len(args["ids"]) == args["perPage"] <= 50
        key = "anilist" if operation == "BatchAnimeById" else "mal"
        rows = [row for row in WORKS if row[key] in args["ids"]]
    else:
        raise ValueError("Unsupported query")
    page, count = args.get("page", 1), args["perPage"]
    offset = (page - 1) * count
    info = {"total": len(rows), "currentPage": page, "hasNextPage": offset + count < len(rows)}
    return {"Page": {"pageInfo": info, "media": [media(r, origin) for r in rows[offset : offset + count]]}}


def child(parent, tag, value, **attributes):
    XML.SubElement(parent, tag, attributes).text = str(value)


def titles(parent, row):
    child(parent, "title", row["romaji"], type="main", **{"xml:lang": "x-jat"})
    child(parent, "title", row["dbTitle"], type="official", **{"xml:lang": "en"})


def title_dump():
    root = XML.Element("animetitles")
    for row in WORKS:
        titles(XML.SubElement(root, "anime", aid=str(row["anidb"])), row)
    return XML.tostring(root, encoding="utf-8", xml_declaration=True)


def anime_xml(row):
    aid = row["anidb"]
    before = row.get("dbBefore", [])
    regular = before + [pair[1] for pair in row["episodes"]] + row.get("dbAfter", [])
    root = XML.Element("anime", id=str(aid), restricted="false")
    child(root, "type", {"TV": "TV Series", "MOVIE": "Movie", "OVA": "OVA"}[row["format"]])
    child(root, "episodecount", len(regular))
    child(root, "startdate", date(row, -len(before)))
    child(root, "enddate", date(row, len(regular) - 1 - len(before)))
    titles(XML.SubElement(root, "titles"), row)
    child(root, "description", row["dbSynopsis"])
    child(root, "picture", f"{aid}-poster.svg")
    child(XML.SubElement(root, "ratings"), "permanent", "7.6")
    child(XML.SubElement(root, "creators"), "name", "Jetty Workshop", type="Animation Work")
    tags = XML.SubElement(root, "tags")
    child(XML.SubElement(tags, "tag"), "name", "Coast")
    child(XML.SubElement(tags, "tag", localspoiler="true"), "name", "Last page")
    related = XML.SubElement(root, "relatedanime")
    for kind, target in row["edges"]:
        peer = ANILIST[target]
        label = "Alternative version" if kind == "ALTERNATIVE" else kind.title()
        child(related, "anime", peer["dbTitle"], id=str(peer["anidb"]), type=label)
    collection = XML.SubElement(root, "episodes")
    for special, episodes_ in enumerate((enumerate(regular, 1), row.get("dbSpecials", []))):
        for num, title in episodes_:
            episode = XML.SubElement(collection, "episode", id=str(aid * 1000 + special * 500 + num))
            child(episode, "epno", ("S" if special else "") + str(num), type=str(1 + special))
            child(episode, "length", 8 if special else row["duration"] + 1)
            child(episode, "airdate", date(row, num - 1 - len(before)))
            child(episode, "title", title, **{"xml:lang": "en"})
            child(episode, "summary", f"A harbor log recounts {title}.")
    return XML.tostring(root, encoding="utf-8", xml_declaration=True)


def artwork(provider, kind):
    color = "#0a506b" if provider == "anilist" else "#843f38"
    width = 160 if kind != "poster" else 80
    return (
        f'<svg xmlns="http://www.w3.org/2000/svg" width="{width}" height="120">'
        f'<rect width="100%" height="120" fill="{color}"/>'
        '<circle cx="48" cy="46" r="18" fill="#ffcb67"/>'
        '<path d="M0 75L80 56L160 82V120H0Z" fill="#16314a"/></svg>'
    ).encode()
