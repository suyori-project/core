"""Declarative SmartViews exercised by both discovery endpoints with PostgreSQL."""

import json
import uuid

from stack import rpc, write


def presentation(stack):
    def bundle(filename, kind, **kwargs):
        write(
            stack.root / "core" / filename, json.dumps({"kind": kind, "apiVersion": "suyori.io/v1", **kwargs})
        )

    def view(name, domain="anime", **settings):
        return {"id": name, "title": name, "domain": domain, "uses": ["home", "discovery"], **settings}

    def feed(name, domain, source):
        return {
            "id": name,
            "title": name,
            "domain": domain,
            "cache_ttl_seconds": 30,
            "stale_while_revalidate_seconds": 120,
            "source": source,
        }

    def field(name, op, value):
        return {"field": name, "op": op, "value": value}

    seen = field("library.status", "eq", "completed")
    watch = field("library.status", "in", ["watching", "completed"])
    bundle(
        "feeds.yaml",
        "CatalogBundle",
        catalogs=[
            feed("anime_local", "anime", {"type": "local_canonical"}),
            feed(
                "trending",
                "show",
                {
                    "type": "plugin_catalog",
                    "plugin_id": "metadata_tmdb",
                    "remote_catalog_id": "tmdb_trending_shows",
                    "filters": {"time_window": "day"},
                },
            ),
            feed(
                "suggested",
                "movie",
                {
                    "type": "plugin_recommendation",
                    "plugin_id": "metadata_tmdb",
                    "seed_statuses": ["completed"],
                    "min_seed_score": 75,
                },
            ),
        ],
    )
    bundle(
        "views.yaml",
        "SmartViewBundle",
        views=[
            view("continuing", "mixed", builtin="continue_watching"),
            view("private_view", builtin="continue_watching"),
            view("plans", builtin="plan_to_watch", base_catalog_ref="anime_local"),
            view("missed", builtin="missed_sequels"),
            view("sequels", builtin="sequels_missed"),
            view("composed", base_view_ref="sequels", filter={"in_view": "plans"}),
            view(
                "linked",
                filter={"relation_exists": {"relation_type": "prequel", "max_depth": 2, "where": seen}},
            ),
            view(
                "scored",
                filter={
                    "all": [
                        field("media.release_year", "gte", 1990),
                        field("media.genres", "contains", "Action"),
                        {"not": watch},
                    ]
                },
                scoring=[{"when": field("media.community_score", "gte", 85), "weight": 4.5}],
                sort=[{"by": "computed_score", "direction": "desc"}],
            ),
            view("no_match", filter=field("library.custom_lists", "contains", "Reader's list")),
            view(
                "series",
                "show",
                base_catalog_ref="trending",
                deduplicate_by="franchise_root",
                sort=[{"by": "catalog.rank", "direction": "asc"}],
            ),
            view("movies", "movie", base_catalog_ref="suggested"),
        ],
    )
    bundle(
        "shelves.yaml",
        "ShelfBundle",
        policy={"allow_profile_overrides": False},
        layouts=[
            {
                "placement": "discover",
                "shelves": [
                    {
                        "id": "restricted",
                        "title": "Restricted",
                        "visible_to_roles": ["admin"],
                        "source": {"smart_view_ref": "private_view"},
                    },
                    {"id": "next", "title": "Next", "source": {"smart_view_ref": "sequels"}},
                    {
                        "id": "plans",
                        "title": "Plans",
                        "source": {"smart_view_ref": "plans"},
                        "exclude_items_from_shelves": ["next"],
                        "empty_behavior": "hide",
                    },
                    {"id": "shows", "title": "Shows", "source": {"smart_view_ref": "series"}},
                    {
                        "id": "direct",
                        "title": "Catalog",
                        "source": {"catalog_ref": "trending"},
                        "degraded_behavior": "hide",
                    },
                    {"id": "films", "title": "Films", "source": {"smart_view_ref": "movies"}},
                    {
                        "id": "staff",
                        "title": "Staff",
                        "source": {"catalog_ref": "anime_local"},
                        "visible_to_roles": ["admin"],
                    },
                ],
            }
        ],
    )


def seed_titles(stack):
    _, alice, _ = stack.actors[0]
    _, bob, _ = stack.actors[1]
    stack.second, stack.third, stack.show, stack.film, stack.other = [str(uuid.uuid4()) for _ in range(5)]
    stack.sql(f"""
        INSERT INTO canonical_media(canonical_id,domain,primary_title,release_year,genres,community_score)
        VALUES
            ('{stack.second}','anime','Pattern II',2001,ARRAY['Action'],72),
            ('{stack.third}','anime','Pattern III',2002,ARRAY['Action'],92),
            ('{stack.show}','show','Pattern series',2019,ARRAY['Action'],91),
            ('{stack.film}','movie','Pattern movie',2024,ARRAY['Action'],90),
            ('{stack.other}','movie','Pattern return',2025,ARRAY['Action'],78);
        INSERT INTO media_external_ids(canonical_id,provider,domain,external_value,source_plugin_id) VALUES
            ('{stack.show}','tmdb','show','101','metadata_tmdb'),
            ('{stack.film}','tmdb','movie','101','metadata_tmdb'),
            ('{stack.other}','tmdb','movie','103','metadata_tmdb');
        INSERT INTO media_relations VALUES
            ('{stack.second}','{stack.media}','prequel','metadata_anilist'),
            ('{stack.second}','{stack.third}','sequel','metadata_anilist'),
            ('{stack.third}','{stack.second}','prequel','metadata_anilist'),
            ('{stack.show}','{stack.media}','prequel','metadata_tmdb'),
            ('{stack.second}','{stack.film}','prequel','metadata_tmdb');
        INSERT INTO library_entries(profile_id,canonical_media_id,status,progress_count,score_normalized) VALUES
            ('{alice}','{stack.media}','completed',3,92),
            ('{alice}','{stack.second}','plan_to_watch',0,NULL),
            ('{alice}','{stack.show}','watching',2,NULL),
            ('{alice}','{stack.film}','completed',1,90),
            ('{alice}','{stack.other}','completed',1,60),
            ('{bob}','{stack.other}','completed',1,88);
        -- This unselected row cannot be decoded as titles. A request that
        -- materializes the entire media table will incorrectly read it.
        INSERT INTO canonical_media(canonical_id,domain,primary_title,titles_json)
        VALUES ('{uuid.uuid4()}','movie','Unselected','{{"invalid":true}}'::jsonb);
    """)


def ids(response):
    return [media["ref"]["canonicalId"] for media in response.get("items", [])]


def view(stack, name, actor=0, replica=None, **page):
    _, profile, access = stack.actors[actor]
    return rpc(
        replica or stack.a,
        "ViewService/EvaluateSmartView",
        {"profileId": profile, "viewId": name, "page": page},
        access,
    )


def layout(stack, actor=0):
    _, profile, access = stack.actors[actor]
    result = rpc(stack.b, "ViewService/GetLayout", {"placement": "discover", "profileId": profile}, access)
    assert not result.get("profileCustomizationAllowed", False)
    return {s["shelfId"]: s for s in result.get("shelves", [])}


def assert_views(stack):
    _, profile, access = stack.actors[0]
    for name in ["missed", "sequels", "plans", "composed"]:
        assert ids(view(stack, name)) == [stack.second], name
        assert ids(view(stack, name, 1)) == [], name
    assert ids(view(stack, "continuing")) == [stack.show]
    assert set(ids(view(stack, "linked"))) == {stack.second, stack.third}
    assert not ids(view(stack, "no_match"))
    scored = view(stack, "scored", pageSize=1)
    assert ids(scored) == [stack.third] and int(scored["page"]["totalSize"]) == 2
    token = scored["page"]["nextPageToken"]
    following = view(stack, "scored", replica=stack.b, pageSize=1, pageToken=token)
    assert ids(following) == [stack.second] and not following["page"].get("nextPageToken")
    rpc(
        stack.a,
        "ViewService/EvaluateSmartView",
        {"profileId": profile, "viewId": "plans", "page": {"pageToken": "bad"}},
        access,
        "invalid_argument",
    )
    rpc(
        stack.a,
        "ViewService/EvaluateSmartView",
        {"profileId": profile, "viewId": "plans"},
        stack.actors[1][2],
        "permission_denied",
    )
    rpc(
        stack.b,
        "ViewService/GetLayout",
        {"profileId": profile, "placement": "discover"},
        None,
        "unauthenticated",
    )
    rpc(
        stack.b,
        "ViewService/GetLayout",
        {"profileId": profile, "placement": "discover"},
        stack.actors[1][2],
        "permission_denied",
    )
    rpc(
        stack.b,
        "ViewService/EvaluateSmartView",
        {"profileId": profile, "viewId": "private_view"},
        access,
        "not_found",
    )
    result = rpc(
        stack.a, "MediaService/GetMedia", {"profileId": profile, "canonicalMediaId": stack.second}, access
    )
    assert {(r["target"]["canonicalId"], r["relationType"]) for r in result["relations"]} == {
        (stack.media, "RELATION_TYPE_PREQUEL"),
        (stack.third, "RELATION_TYPE_SEQUEL"),
    }
    assert all(r["titles"] and r["target"]["domain"] == "MEDIA_DOMAIN_ANIME" for r in result["relations"])
    for domain, expected in [
        ("ANIME", {stack.media, stack.second, stack.third}),
        ("SHOW", {stack.show}),
        ("MOVIE", {stack.film, stack.other}),
    ]:
        response = rpc(
            stack.b,
            "MediaService/SearchMedia",
            {"profileId": profile, "domain": "MEDIA_DOMAIN_" + domain, "query": "Pattern"},
            access,
        )
        assert set(ids(response)) == expected, domain
        assert all(i["ref"]["domain"] == "MEDIA_DOMAIN_" + domain for i in response["items"])
    print(
        "Both replicas selected typed views, scoped library filters, relation targets and disjoint searches"
    )
