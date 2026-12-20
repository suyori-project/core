"""Provider precedence, batched imports, offsets and concurrent canonical identity."""

import json
import threading
import uuid
from concurrent.futures import ThreadPoolExecutor

from metadata_stack import MetadataStack, providers
from stack import wait_for


def cold(stack, domain, title):
    stack.provider.barrier = threading.Barrier(2)
    try:
        with ThreadPoolExecutor(2) as pool:
            first, second = [
                pool.submit(stack.search, domain, title, address) for address in (stack.a, stack.b)
            ]
            [cid] = first.result()
            assert second.result() == [cid]
    finally:
        stack.provider.barrier = None
    assert stack.sql(f"SELECT count(*) FROM canonical_media WHERE domain='{domain}'") == "1"
    assert stack.aliases(cid) == "imdb,simkl,tmdb,trakt,tvdb"
    return cid


def check_search(stack):
    show = cold(stack, "show", "Harbor Signal")
    assert stack.row(show) == ["Harbor Signal (TVDB)", "TMDB overview Harbor Signal", "metadata_tmdb"], (
        stack.row(show)
    )
    film = cold(stack, "movie", "Quiet Orbit")
    assert stack.row(film) == ["Quiet Orbit (TMDB)", "TVDB overview Quiet Orbit", "metadata_tvdb"], stack.row(
        film
    )
    assert not stack.detail(film).get("episodes")
    assert stack.sql("SELECT count(*) FROM media_ingestion WHERE jsonb_array_length(sources)=2") == "2"
    # Count the two concurrent title lookups before episode hydration. TMDB
    # also needs one series detail request to enumerate seasons.
    counts = stack.provider.metadata.metrics()["providers"]
    assert all(1 <= counts[p]["detail"] <= 4 for p in ("tmdb", "tvdb"))
    detail = stack.detail(show)
    assert detail["media"]["metadata"]["backdropUrl"].endswith("/tmdb/1399/backdrop.png")
    assert detail["media"]["metadata"]["nextAiringAt"] == "2032-01-02T00:00:00Z"
    assert detail["media"]["metadata"]["nextAiringEpisode"] == 2
    episodes = detail["episodes"]
    assert len(episodes) == 4
    [episode] = [
        e
        for e in episodes
        if e["episodeRef"].get("seasonNumber") == 1 and e["episodeRef"]["episodeNumber"] == 1
    ]
    assert episode["runtimeSeconds"] == 2580
    assert episode["airedAt"] == "2011-04-17T00:00:00Z"
    assert episode["stillUrl"].endswith("/tvdb/3254641/still.png")
    assert {
        (entry["provider"], entry["value"], entry["domain"]) for entry in episode["episodeRef"]["externalIds"]
    } == {("tvdb", "3254641", "MEDIA_DOMAIN_SHOW"), ("tmdb", "63056", "MEDIA_DOMAIN_SHOW")}
    assert (
        stack.sql(
            f"SELECT runtime_seconds FROM canonical_episodes WHERE canonical_media_id='{show}' AND season_number=1 AND episode_number=1"
        )
        == "2580"
    )
    fetched = stack.provider.metadata.metrics()["providers"]
    assert fetched["tmdb"]["detail"] <= counts["tmdb"]["detail"] + 1
    assert fetched["tvdb"]["detail"] == counts["tvdb"]["detail"]
    assert all(fetched[p]["episodes"] > 0 for p in ("tmdb", "tvdb"))
    assert stack.search("show", "Harbor Signal") == [show]
    assert stack.detail(show)["episodes"] == episodes
    repeated = stack.provider.metadata.metrics()["providers"]
    for provider in ("tmdb", "tvdb"):
        assert fetched[provider]["episodes"] == repeated[provider]["episodes"]
        assert fetched[provider]["detail"] == repeated[provider]["detail"]
    print(
        "Two concurrent replica searches converged on one ID per domain with five aliases, opposite field precedence and TVDB episode data"
    )
    return show


def find(stack, provider, value, domain="anime"):
    return stack.sql(
        f"SELECT canonical_id FROM media_external_ids WHERE provider='{provider}' AND external_value='{value}' AND domain='{domain}'"
    )


def check_anime(stack):
    provider = stack.provider
    stack.connect("mal")
    cid = find(stack, "anilist", 101)
    assert cid and cid == find(stack, "anidb", 103) == find(stack, "mal", 102)
    assert stack.row(cid) == [
        "The Tide Almanac",
        "An apprentice and a keeper trace the origins of a salt-stained calendar.",
        "metadata_anilist",
    ], stack.row(cid)
    assert stack.sql(f"SELECT total_episodes FROM canonical_media WHERE canonical_id='{cid}'") == "12"
    assert stack.sql("SELECT count(*) FROM media_relations") == "0"
    assert stack.sql("SELECT count(*) FROM media_relation_claims") == "4"
    assert provider.anime.counts["BatchAnimeById"] == 1 and not provider.anime.counts["AnimeEpisodes"]
    for mal_id in (106, 110):
        provider.rest.edit("mal", "alice", "anime", mal_id, status="plan_to_watch")
    stack.sync("mal", pullRemote=True)
    assert provider.anime.counts["BatchAnimeById"] == 2 and not provider.anime.counts["AnimeEpisodes"]
    assert stack.sql("SELECT count(*) FROM canonical_media WHERE domain='anime'") == "3"
    assert stack.sql("SELECT count(*) FROM media_relations WHERE source_plugin_id='metadata_anilist'") == "4"
    assert stack.sql("SELECT count(*) FROM media_relations") == "4"
    rules = json.loads(
        stack.sql(f"SELECT numbering->'rules' FROM media_ingestion WHERE canonical_id='{cid}'")
    )
    assert any(
        r["source"]["provider"] == "anilist"
        and r["target"]["provider"] == "tvdb"
        and r["target_season"] == 2
        and r["offset"] == 12
        for r in rules
    )
    print(
        "MAL import batched two relation targets, resolved delayed edges and stored four distinct relations with configured source priority"
    )
    stack.restart()
    detail = stack.detail(cid)
    planned = stack.detail(find(stack, "anilist", 109))["media"]["metadata"]
    assert planned["nextAiringEpisode"] == 1
    assert planned["nextAiringAt"] == "2032-01-02T03:04:05Z"
    target = find(stack, "anilist", 105)
    assert {r["relationType"]: r["target"]["canonicalId"] for r in detail["relations"]} == {
        "RELATION_TYPE_SEQUEL": target,
        "RELATION_TYPE_ALTERNATIVE": find(stack, "anilist", 109),
    }
    assert stack.detail(target)["relations"][0]["target"]["canonicalId"] == cid
    episodes = detail["episodes"]
    regular = [e for e in episodes if e["episodeRef"]["kind"] == "EPISODE_KIND_REGULAR"]
    assert len(regular) == 12 and len(episodes) == 13
    assert sorted(e["episodeRef"]["episodeNumber"] for e in regular) == list(range(1, 13))
    start = next(e for e in regular if e["episodeRef"]["episodeNumber"] == 1)
    assert start["titles"][0]["value"] == "The First Sounding"
    assert start["runtimeSeconds"] == 1500
    assert detail["media"]["metadata"]["backdropUrl"].endswith("/anilist/101-banner.svg")
    assert start["airedAt"] == "2023-04-15T00:00:00Z"
    assert start["stillUrl"].endswith("/anilist/101-episode-1.svg")
    assert {
        (entry["provider"], entry["value"], entry["domain"]) for entry in start["episodeRef"]["externalIds"]
    } == {("anidb_episode", "103003", "MEDIA_DOMAIN_ANIME"), ("anilist", "101:1", "MEDIA_DOMAIN_ANIME")}
    assert start["episodeRef"]["absoluteNumber"] == 1
    assert [e["episodeRef"]["episodeNumber"] for e in episodes if e not in regular] == [3]
    assert len({e["episodeRef"]["canonicalEpisodeId"] for e in episodes}) == 13
    assert (
        stack.sql(
            f"SELECT count(*) FROM canonical_episodes WHERE canonical_media_id='{cid}' AND kind='regular' AND episode_number=1 AND runtime_seconds=1500"
        )
        == "1"
    )
    assert find(stack, "tvdb", 71) != find(stack, "tvdb", 71, "movie")
    assert find(stack, "tmdb", 1399) != find(stack, "tmdb", 1399, "show")
    print(
        "After restart AniDB 3–14 matched entry episodes 1–12, special 3 stayed separate and out-of-slice regular episodes were omitted"
    )


def check_history(stack, show):
    source = stack.provider.rest
    source.edit("simkl", "alice", "show", 202, status="watching", episodes=[(1, 11)])
    stack.connect("simkl")
    profile = stack.actors[0][1]
    assert (
        stack.sql(f"""SELECT e.season_number,e.episode_number FROM watched_episodes w JOIN canonical_episodes e USING(canonical_media_id,canonical_episode_id)
                    WHERE w.canonical_media_id='{show}' AND profile_id='{profile}' AND completed""")
        == "1|1"
    )
    stack.connect("trakt")
    next_id = stack.sql(
        f"SELECT canonical_episode_id FROM canonical_episodes WHERE canonical_media_id='{show}' AND season_number=1 AND episode_number=2"
    )
    stack.library(
        "MarkEpisodeWatched",
        canonicalMediaId=show,
        canonicalEpisodeId=next_id,
        watched=True,
        idempotencyKey=str(uuid.uuid4()),
    )
    wait_for(stack.drained)
    assert source.item("trakt", "alice", "show", 201)["episode_plays"] == {"1x21": 1, "1x22": 1}
    assert set(map(tuple, source.item("simkl", "alice", "show", 202)["episodes"])) == {(1, 11), (1, 12)}
    assert (
        stack.sql(
            f"SELECT progress_count FROM library_entries WHERE canonical_media_id='{show}' AND profile_id='{profile}'"
        )
        == "2"
    )
    print(
        "Simkl S01E11 imported as S01E01 and two watched episodes reached Trakt as 21 and 22 with progress count 2"
    )


def episode_one(stack, show):
    [ep] = [
        e
        for e in stack.detail(show)["episodes"]
        if e["episodeRef"].get("seasonNumber") == 1 and e["episodeRef"]["episodeNumber"] == 1
    ]
    return ep


def check_outages(stack):
    fixture = stack.provider.metadata
    fixture.outage("tvdb", 429, retry_after=3)
    [show] = stack.search("show", "Harbor Signal")
    assert stack.row(show) == ["Harbor Signal (TMDB)", "TMDB overview Harbor Signal", "metadata_tmdb"]
    count = fixture.metrics()["providers"]["tvdb"].get("429", 0)
    assert count == 1, count
    assert stack.search("show", "Harbor Signal", stack.b) == [show]
    assert fixture.metrics()["providers"]["tvdb"]["429"] == count
    position = episode_one(stack, show)
    assert position["runtimeSeconds"] == 3420
    fixture.recover("tvdb")

    # Wait for the adapter's independent Retry-After delay using a bounded
    # poll. The same provider IDs must converge without a new canonical ID.
    def recovered():
        return (
            stack.search("show", "Harbor Signal", stack.b) == [show]
            and stack.row(show)[0] == "Harbor Signal (TVDB)"
        )

    wait_for(recovered, timeout=25)
    wait_for(lambda: episode_one(stack, show)["runtimeSeconds"] == 2580, timeout=25)
    assert (
        episode_one(stack, show)["episodeRef"]["canonicalEpisodeId"]
        == position["episodeRef"]["canonicalEpisodeId"]
    )
    assert (
        stack.sql(
            f"SELECT metadata_plugin_id FROM canonical_episodes WHERE canonical_media_id='{show}' AND season_number=1 AND episode_number=1"
        )
        == "metadata_tvdb"
    )
    print("The preferred episode source recovered without changing the episode ID")
    assert stack.aliases(show) == "imdb,simkl,tmdb,trakt,tvdb"
    fixture.outage("tmdb", 503)
    [film] = stack.search("movie", "Quiet Orbit")
    assert stack.row(film) == ["Quiet Orbit (TVDB)", "TVDB overview Quiet Orbit", "metadata_tvdb"]
    assert fixture.metrics()["providers"]["tmdb"].get("503", 0) > 0
    fixture.recover("tmdb")
    stack.sql(
        f"UPDATE media_ingestion SET refresh_after=NOW()-interval '1 second' WHERE canonical_id='{film}'"
    )

    def recovered_movie():
        return (
            stack.search("movie", "Quiet Orbit", stack.b) == [film]
            and stack.row(film)[0] == "Quiet Orbit (TMDB)"
        )

    wait_for(recovered_movie, timeout=25)
    assert stack.row(film)[1:] == ["TVDB overview Quiet Orbit", "metadata_tvdb"]
    fixture.outage("tvdb")
    stack.sql(
        f"UPDATE media_ingestion SET refresh_after=NOW()-interval '1 second' WHERE canonical_id='{show}'"
    )
    assert stack.search("show", "Harbor Signal") == [show]
    assert stack.row(show) == ["Harbor Signal (TVDB)", "TMDB overview Harbor Signal", "metadata_tmdb"]
    assert stack.sql("SELECT count(*) FROM canonical_media") == "2"
    print(
        "Cold 429 and 503 preserved independent metadata, respected Retry-After and repaired the same IDs. A warm outage retained prior preferred fields"
    )


def check_rollback(stack):
    stack.sql("""
       CREATE FUNCTION reject_observation() RETURNS trigger LANGUAGE plpgsql AS $rollback$
       BEGIN RAISE EXCEPTION 'fixture rollback'; END;
       $rollback$;
       CREATE TRIGGER reject_observation BEFORE INSERT ON media_ingestion FOR EACH ROW EXECUTE FUNCTION reject_observation();
    """)
    stack.search("movie", "Quiet Orbit", error="internal")
    assert stack.sql("SELECT count(*) FROM canonical_media") == "0"
    assert stack.sql("SELECT count(*) FROM media_external_ids") == "0"
    stack.sql("DROP TRIGGER reject_observation ON media_ingestion; DROP FUNCTION reject_observation()")
    print("A failed provenance write rolled back the canonical row and every alias")


def main():
    with providers() as provider, MetadataStack(provider) as stack:
        stack.setup()
        show = check_search(stack)
        check_anime(stack)
        check_history(stack, show)
    with providers() as provider, MetadataStack(provider) as stack:
        stack.setup()
        check_rollback(stack)
        check_outages(stack)


if __name__ == "__main__":
    main()
