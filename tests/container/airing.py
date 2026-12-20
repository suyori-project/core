"""Airing calendar, SmartViews and signed notification delivery over real RPCs."""

import json
import uuid

from linking import upstreams
from notifications import endpoint, queue
from shelves import ids, view
from stack import ENGINE, Stack, get, rpc, run, wait_for, write

SCHEDULE = "MediaService/GetAiringSchedule"
EVENT = "new_episode_aired"
WINDOW = {"startAt": "2020-04-01T00:00:00Z", "endAt": "2020-04-03T00:00:00Z"}


class Calendar(Stack):
    def config(self, public, ops):
        return (
            super().config(public, ops)
            + """
presentation:
  smart_view_files: ["airings.yaml"]
"""
        )

    def setup(self, host, origin):
        self.postgres()
        self.core_plugins += f"""
  - id: notify_webhook
    endpoint: http://{host}/plugins/notify_webhook
    categories: [notifications]
    timeout_ms: 3000
"""
        definitions = [
            {
                "id": "unwatched",
                "domain": "show",
                "filter": {"field": "library.has_unwatched_aired_episodes", "op": "eq", "value": True},
            },
            {"id": "followups", "domain": "mixed", "builtin": "sequels_you_missed"},
        ]
        write(
            self.root / "core/airings.yaml",
            json.dumps(
                {
                    "kind": "SmartViewBundle",
                    "apiVersion": "suyori.io/v1",
                    "views": [{"title": d["id"], "uses": ["home"], **d} for d in definitions],
                }
            ),
        )
        self.launch(origin)
        self.seed()
        self.show, self.film, self.six = [str(uuid.uuid4()) for _ in range(3)]
        owner, other = (actor[1] for actor in self.actors[:2])
        self.sql(f"""
            BEGIN;
            INSERT INTO canonical_media(canonical_id, domain, primary_title, release_status, total_episodes)
            VALUES ('{self.show}','show','A new season','releasing',24),
                   ('{self.film}','movie','A feature','finished',1);
            UPDATE canonical_media SET next_airing_episode=6, next_airing_at='2120-04-06',
                backdrop_url='https://media.example.org/backdrop.jpg' WHERE canonical_id='{self.show}';
            INSERT INTO canonical_episodes(canonical_episode_id, canonical_media_id, kind, season_number,
                        episode_number, aired_at, is_filler, is_recap, still_url)
            SELECT CASE WHEN n=6 THEN '{self.six}'::uuid ELSE gen_random_uuid() END,
                '{self.show}','regular',1,n,
                (CASE WHEN n<=5 THEN DATE '2020-03-31' ELSE DATE '2120-03-31' END) + n,
                n=1, n=2, 'https://media.example.org/frame.jpg' FROM generate_series(1,24) n;
            INSERT INTO canonical_episodes(canonical_episode_id, canonical_media_id, kind, episode_number, aired_at)
            VALUES (gen_random_uuid(),'{self.film}','regular',1,'2020-04-01'),
                   (gen_random_uuid(),'{self.show}','special',1,'2020-03-20');
            UPDATE canonical_episodes SET aired_at='2020-04-01'
                WHERE canonical_media_id='{self.media}' AND episode_number IN (1,2);
            INSERT INTO library_entries(profile_id,canonical_media_id,status,progress_count)
            VALUES ('{owner}','{self.show}','watching',5),('{other}','{self.show}','paused',2);
            COMMIT;
        """)


def check_pages(stack):
    _, owner, access = stack.actors[0]
    _, other, guest = stack.actors[1]
    rpc(stack.a, SCHEDULE, WINDOW, None, "unauthenticated")
    rpc(stack.a, SCHEDULE, {**WINDOW, "profileId": other}, access, "permission_denied")
    for invalid in [
        {},
        {"endAt": WINDOW["endAt"]},
        {**WINDOW, "startAt": WINDOW["endAt"]},
        {**WINDOW, "endAt": "2019-01-01T00:00:00Z"},
        {**WINDOW, "domain": "MEDIA_DOMAIN_MOVIE"},
        {**WINDOW, "profileId": ""},
        {**WINDOW, "page": {"pageToken": "abc"}},
    ]:
        rpc(stack.a, SCHEDULE, invalid, access, "invalid_argument")
    page = rpc(stack.a, SCHEDULE, WINDOW, access)
    assert len(page["entries"]) == 4 and not page["page"].get("nextPageToken")
    assert all("profileEntry" not in row["media"] for row in page["entries"])

    request = {**WINDOW, "profileId": owner}
    entries, continuation = [], ""
    for i in range(4):
        result = rpc(
            [stack.a, stack.b][i % 2],
            SCHEDULE,
            {**request, "page": {"pageSize": 1, "pageToken": continuation}},
            access,
        )
        [entry] = result["entries"]
        entries.append(entry)
        continuation = result["page"].get("nextPageToken", "")
        assert bool(continuation) == (i < 3)
        if i == 0:
            resume = {"page": {"pageToken": continuation}}
            for altered, caller in [
                (WINDOW, access),
                (WINDOW, guest),
                ({**request, "domain": "MEDIA_DOMAIN_SHOW"}, access),
                ({**request, "endAt": "2020-04-02T00:00:00Z"}, access),
            ]:
                rpc(stack.b, SCHEDULE, {**altered, **resume}, caller, "invalid_argument")
    for row in entries:
        episode, media = row["episode"], row["media"]
        if media["ref"]["canonicalId"] == stack.show:
            overlay = media["profileEntry"]
            assert overlay["profileId"] == owner and overlay["progressCount"] == 5
            assert overlay["status"] == "WATCH_STATUS_WATCHING"
            assert media["metadata"]["nextAiringEpisode"] == 6
            assert media["metadata"]["nextAiringAt"] == "2120-04-06T00:00:00Z"
            assert media["metadata"]["backdropUrl"].endswith("/backdrop.jpg")
            assert episode["isFiller"] == (episode["episodeRef"]["episodeNumber"] == 1)
            assert episode["isRecap"] == (episode["episodeRef"]["episodeNumber"] == 2)
            assert episode["stillUrl"].endswith("/frame.jpg")
        else:
            assert media["ref"]["canonicalId"] == stack.media and "profileEntry" not in media
    keys = [
        (
            r["episode"]["airedAt"],
            r["media"]["ref"]["canonicalId"],
            r["episode"]["episodeRef"]["canonicalEpisodeId"],
        )
        for r in entries
    ]
    assert keys == sorted(set(keys)) and len(keys) == 4
    assert [r["episode"] for r in entries] == [r["episode"] for r in page["entries"]]
    result = rpc(stack.b, SCHEDULE, {**WINDOW, "profileId": other, "domain": "MEDIA_DOMAIN_SHOW"}, guest)
    assert [e["media"]["profileEntry"]["progressCount"] for e in result["entries"]] == [2, 2]
    precise = {
        "startAt": "2020-04-01T00:00:00.000000001Z",
        "endAt": "2020-04-02T00:00:00.000000001Z",
    }
    [second] = rpc(stack.a, SCHEDULE, precise, access)["entries"]
    assert second["episode"]["episodeRef"]["episodeNumber"] == 2
    assert len(rpc(stack.a, SCHEDULE, {**WINDOW, "domain": "MEDIA_DOMAIN_ANIME"}, guest)["entries"]) == 2
    print(
        "Half-open UTC calendar pages retained tie order, rich episode fields and isolated profile overlays"
    )


def check_sequels(stack):
    owner = stack.actors[0][1]
    missing, plan, seen, upcoming, delayed, prequel = [str(uuid.uuid4()) for _ in range(6)]
    stack.sql(f"""
        INSERT INTO canonical_media(canonical_id, domain, primary_title, release_status) VALUES
            ('{missing}','anime','New chapter','releasing'),('{plan}','anime','Planned','finished'),
            ('{seen}','anime','Seen','finished'),('{upcoming}','anime','Soon','not_yet_released'),
            ('{delayed}','anime','Delayed','releasing'),('{prequel}','anime','Wrong edge','finished');
        INSERT INTO canonical_episodes(canonical_episode_id,canonical_media_id,kind,episode_number,aired_at)
            VALUES (gen_random_uuid(),'{delayed}','regular',1,NOW()+interval '1 day');
        INSERT INTO media_relations(source_id,target_id,relation_type,source_plugin_id)
            SELECT '{stack.media}', canonical_id, 'sequel','metadata_anilist'
            FROM canonical_media WHERE canonical_id NOT IN ('{prequel}','{stack.media}');
        INSERT INTO media_relations VALUES ('{stack.media}','{prequel}','prequel','metadata_anilist');
        INSERT INTO library_entries(profile_id,canonical_media_id,status,progress_count)
            VALUES ('{owner}','{stack.media}','completed',3),
                   ('{owner}','{plan}','plan_to_watch',0),('{owner}','{seen}','completed',1);
    """)
    assert set(ids(view(stack, "followups"))) == {missing, plan}
    assert not ids(view(stack, "followups", 1))
    where = f"WHERE profile_id='{owner}' AND canonical_media_id='{stack.media}'"
    stack.sql(f"UPDATE library_entries SET status='watching',progress_count=2 {where}")
    assert not ids(view(stack, "followups"))
    stack.sql(f"UPDATE library_entries SET progress_count=3 {where}")
    assert set(ids(view(stack, "followups", replica=stack.b))) == {missing, plan}
    stack.sql(
        f"UPDATE canonical_episodes SET aired_at=NOW()+interval '1 day' WHERE canonical_episode_id='{stack.episodes[2]}'"
    )
    assert not ids(view(stack, "followups"))
    print("Forward same-domain sequels included missing and planned titles only after the prior finale")


def check_finished_dates(stack):
    stack.sql(f"UPDATE canonical_media SET release_status='finished' WHERE canonical_id='{stack.show}'")
    assert not ids(view(stack, "unwatched"))
    stack.sql(f"UPDATE canonical_episodes SET aired_at=NULL WHERE canonical_episode_id='{stack.six}'")
    assert ids(view(stack, "unwatched", replica=stack.b)) == [stack.show]
    stack.sql(f"UPDATE canonical_media SET release_status='releasing' WHERE canonical_id='{stack.show}'")
    assert not ids(view(stack, "unwatched"))
    stack.sql(f"UPDATE canonical_episodes SET aired_at='2120-04-06' WHERE canonical_episode_id='{stack.six}'")
    print("Finished titles filled a missing date without counting explicit future premieres")


def check_premiere(stack, receiver):
    def receipts(code):
        return [
            event
            for line in (receiver / "events").read_text().splitlines()
            for event, name, status in [line.split()]
            if name == EVENT and int(status) == code
        ]

    owner = stack.actors[0][1]
    assert not ids(view(stack, "unwatched"))
    assert ids(view(stack, "unwatched", 1)) == [stack.show]
    assert not queue(stack, EVENT)
    stack.sql(f"""
        UPDATE canonical_episodes SET aired_at=NOW() WHERE canonical_episode_id='{stack.six}';
        UPDATE library_entries SET status='watching', progress_count=5
            WHERE profile_id='{owner}' AND canonical_media_id='{stack.show}';
    """)
    assert ids(view(stack, "unwatched", replica=stack.b)) == [stack.show]
    wait_for(lambda: len(receipts(429)) == 1)
    [original] = receipts(429)
    wait_for(lambda: queue(stack, EVENT, "AND attempts=1 AND last_error IS NOT NULL") == [original])
    assert (
        stack.sql(f"""
        SELECT payload_json=jsonb_build_object('event_type','{EVENT}') AND profile_id IS NULL
               AND plugin_id IS NULL AND canonical_media_id IS NULL
        FROM infra_outbox WHERE event_id='{original}'
    """)
        == "t"
    )
    run(ENGINE, "stop", "-t", "1", stack.containers["a"], stack.containers["b"])
    write(receiver / "mode", "204")
    run(ENGINE, "start", stack.containers["a"], stack.containers["b"])
    for host in [stack.a, stack.b]:
        wait_for(lambda host=host: get("http://" + host + "/readyz")[0] == 200)
    wait_for(lambda: queue(stack, EVENT, "AND completed_at IS NOT NULL") == [original])
    assert receipts(204) == [original] and receipts(429) == [original]
    assert (
        stack.sql(f"""
        SELECT count(*)=1 AND bool_and(profile_id='{owner}' AND canonical_episode_id='{stack.six}')
        FROM episode_airing_notices
    """)
        == "t"
    )
    assert queue(stack, EVENT) == [original]
    assert ids(view(stack, "unwatched")) == [stack.show]
    print(
        "Five of 24 aired became six, with one signed event and stable retry ID across both replica restarts"
    )

    # Air the next episode while both replicas are down and correct the
    # previous date. A profile that starts Watching later gets no backlog.
    run(ENGINE, "stop", "-t", "1", stack.containers["a"], stack.containers["b"])
    stack.sql(f"""
        UPDATE canonical_episodes SET aired_at=NOW()
        WHERE canonical_media_id='{stack.show}' AND (episode_number IN (6,7) OR kind='special');
    """)
    stack.sql(f"""
        UPDATE library_entries SET status='watching'
        WHERE profile_id='{stack.actors[1][1]}' AND canonical_media_id='{stack.show}';
    """)
    run(ENGINE, "start", stack.containers["a"], stack.containers["b"])
    wait_for(lambda: len(queue(stack, EVENT, "AND completed_at IS NOT NULL")) == 2)
    assert receipts(204) == queue(stack, EVENT)
    assert (
        stack.sql(f"""
        SELECT count(*)=2 AND bool_and(n.profile_id='{owner}' AND e.episode_number IN (6,7))
        FROM episode_airing_notices n JOIN canonical_episodes e USING(canonical_episode_id)
    """)
        == "t"
    )
    assert len(queue(stack, EVENT)) == 2
    print("One offline premiere survived downtime, with no duplicate on date correction or late subscription")


def main():
    with endpoint() as (host, receiver), upstreams() as provider, Calendar() as stack:
        stack.setup(host, provider.base)
        check_pages(stack)
        check_sequels(stack)
        check_finished_dates(stack)
        check_premiere(stack, receiver)


if __name__ == "__main__":
    main()
