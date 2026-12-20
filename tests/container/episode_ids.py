"""Upgrade the prior PostgreSQL schema with conflicting episode observations."""

import json
import threading
import uuid
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from stack import Stack

MIGRATIONS = Path(__file__).resolve().parents[2] / "crates/suyori-infra/migrations"


def identity(provider, value, domain="show"):
    return {
        "domain": domain,
        "provider": provider,
        "value": value,
        "confidence": 1.0,
        "source_plugin_id": "metadata",
    }


def insert(stack, name, domain, observations):
    media, episode = uuid.uuid4(), uuid.uuid4()
    stack.sql(f"""
        INSERT INTO canonical_media (canonical_id,domain,primary_title)
        VALUES ('{media}','{domain}','{name}');
        INSERT INTO canonical_episodes
            (canonical_episode_id,canonical_media_id,kind,season_number,episode_number,external_ids_json)
        VALUES ('{episode}','{media}','regular',1,1,'{json.dumps(observations)}');
    """)
    return episode


def check_ownership():
    # Keep the actual historical table and rows. The service suite separately
    # applies the embedded migrations to a new database at startup.
    with Stack() as db:
        db.postgres()
        previous = sorted(p for p in MIGRATIONS.glob("*.sql") if p.name[:4] <= "0016")
        db.sql("\n".join(path.read_text() for path in previous))
        local = identity("local_episode", "1")
        duplicate = identity("tmdb", "63056")
        first = insert(db, "Northern", "show", [duplicate, local, identity("imdb", "tt1234567")])
        second = insert(db, "Southern", "show", [local, identity("TMDB", "063056")])
        anime = insert(db, "Eastern", "anime", [identity("tmdb", "63056", "anime"), duplicate])
        db.sql((MIGRATIONS / "0017_episode_id_owners.sql").read_text())

        def identifiers(episode, table="mapped_episodes"):
            return json.loads(
                db.sql(f"""
                SELECT external_ids_json FROM {table} WHERE canonical_episode_id='{episode}'
            """)
            )

        assert identifiers(first, "canonical_episodes") == [duplicate, local, identity("imdb", "tt1234567")]
        assert identifiers(second, "canonical_episodes") == [local, identity("TMDB", "063056")]
        assert identifiers(first) == [local, identity("imdb", "tt1234567")]
        assert identifiers(second) == [local]
        assert identifiers(anime) == [identity("tmdb", "63056", "anime")]
        assert (
            db.sql("""
            SELECT count(*) FROM episode_id_owners WHERE domain='show' AND provider='tmdb'
            AND external_value='63056' AND canonical_episode_id IS NULL
        """)
            == "1"
        )
        print("Migration preserved raw claims, separated parent-local numbers and withheld disputed IDs")

        barrier = threading.Barrier(2)
        claim = identity("tvdb", "3254641")

        def compete(episode):
            barrier.wait(timeout=10)
            db.sql(f"""
                BEGIN;
                UPDATE canonical_episodes SET external_ids_json=external_ids_json||'{json.dumps([claim])}'::jsonb
                WHERE canonical_episode_id='{episode}';
                SELECT pg_sleep(0.25);
                COMMIT;
            """)

        with ThreadPoolExecutor(2) as pool:
            list(pool.map(compete, [first, second]))
        [winner] = [episode for episode in [first, second] if claim in identifiers(episode)]
        loser = first if first != winner else second
        db.sql(f"""
            UPDATE canonical_episodes SET external_ids_json=external_ids_json WHERE canonical_episode_id='{loser}';
            SELECT bind_episode_ids(NULL);
        """)
        assert claim in identifiers(winner) and claim not in identifiers(loser)
        assert duplicate not in identifiers(first) and len(identifiers(loser, "canonical_episodes")) >= 3
        assert db.sql("""
            SELECT canonical_episode_id FROM episode_id_owners WHERE domain='show'
            AND scope='provider' AND provider='tvdb' AND external_value='3254641'
        """) == str(winner)
        print("Concurrent refreshes assigned one stable owner, including after the losing writer retried")


if __name__ == "__main__":
    check_ownership()
