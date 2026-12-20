"""Two-Core export, empty-cluster restore and merge tests using generated data."""

import hashlib
import secrets
import uuid

from portable_checks import isolation, malformed, mapping, policies, revoked_upload
from portable_wire import FAIL, KEEP, PREFER, export, inspect, restore
from stack import CORE, ENGINE, Stack, get, rpc, run, wait_for, write


class Cluster(Stack):
    def launch_portable(self):
        self.postgres()
        for name, public, ops in [("a", self.a, self.ops_a), ("b", self.b, self.ops_b)]:
            base = self.config(public, ops).split("plugins:")[0]
            config = (
                base
                + """
plugins: []
identity:
  rbac:
    roles:
      household: {multi_profile: true, max_profiles: 3}
"""
            )
            write(self.root / "core" / name, config)
            self.start(name, "-v", self.mount("core"), CORE, "--config", f"/fixture/{name}")
            wait_for(lambda public=public: get(f"http://{public}/readyz")[0] == 200)
        assert (
            self.sql(
                "SELECT count(*)>=2 AND bool_and(ssl) FROM pg_stat_ssl JOIN pg_stat_activity USING(pid) WHERE client_addr IS NOT NULL"
            )
            == "t"
        )

    def load(self):
        self.seed()
        user, main, token = self.actors[0]
        foreign = self.actors[1][1]
        self.sql(f"UPDATE users SET roles=ARRAY['household'] WHERE user_id='{user}'")
        self.other = rpc(self.b, "ProfileService/CreateProfile", {"name": "Evening"}, token)["profile"][
            "profileId"
        ]
        self.movie, self.show = str(uuid.uuid4()), str(uuid.uuid4())
        self.marker = secrets.token_hex(28)
        rpc(
            self.a,
            "ProfileService/UpdateProfile",
            {
                "profileId": self.other,
                "defaultDomain": "MEDIA_DOMAIN_MOVIE",
                "playbackPreferences": {
                    "preferredAudioLanguages": ["de", "ja"],
                    "autoSkipIntro": True,
                    "preferOriginalAudio": True,
                },
            },
            token,
        )
        self.sql(f"""
            INSERT INTO canonical_media(canonical_id,domain,primary_title,total_episodes,release_year)
                VALUES ('{self.movie}','movie','Rain',1,2002),('{self.show}','show','Rain',12,2009);
            INSERT INTO media_external_ids(canonical_id,provider,domain,external_value,source_plugin_id)
                VALUES ('{self.movie}','tmdb','movie','41','metadata_tmdb'),('{self.show}','tmdb','show','41','metadata_tmdb');
            INSERT INTO profile_tracker_links(profile_id,plugin_id,account_handle,encrypted_tokens_aead,aead_nonce)
                VALUES ('{main}','tracker','{self.marker}',decode('{self.marker}','hex'),decode('{self.marker}','hex'));
            UPDATE users SET external_subject='{self.marker}' WHERE user_id='{user}';
            UPDATE profiles SET playback_prefs_json=jsonb_build_object('presence_plugin_id','{self.marker}',
                'extension','{self.marker}') WHERE profile_id='{main}';
            INSERT INTO library_entries(profile_id,canonical_media_id,status,progress_count,rewatch_count,
                score_normalized,notes,is_private,custom_lists,started_at)
                VALUES ('{main}','{self.media}','watching',2,1,83,E'Line one\n映像',true,
                    ARRAY['Café','a,b','Repeat'],now()-interval '5 days'),
                    ('{self.other}','{self.movie}','paused',0,0,NULL,'Evening only',false,ARRAY[]::text[],NULL),
                    ('{self.other}','{self.show}','plan_to_watch',0,0,0,'Shows',false,ARRAY['Long'],NULL),
                    ('{foreign}','{self.show}','paused',0,0,50,'Other viewer',false,ARRAY[]::text[],NULL);
        """)
        # Ensure an incompressible note crosses multiple Connect envelopes.
        self.sql(
            f"UPDATE library_entries SET notes=notes||'{secrets.token_hex(90000)}' WHERE profile_id='{main}'"
        )
        for profile, media, episode, position in [
            (main, self.media, self.episodes[0], 90.0),
            (main, self.media, self.episodes[1], 12.345678901234567),
            (self.other, self.movie, None, 42.125),
        ]:
            request = {
                "profileId": profile,
                "canonicalMediaId": media,
                "positionSeconds": position,
                "durationSeconds": 100,
                "idempotencyKey": str(uuid.uuid4()),
            }
            if episode:
                request["canonicalEpisodeId"] = episode
            rpc(self.b, "PlaybackService/ReportPlaybackProgress", request, token)

    def destination(self):
        user, _, token = self.actors[0]
        digest = hashlib.sha256(token.encode()).hexdigest()
        self.sql(f"""
            INSERT INTO users(user_id,identity_plugin_id,external_subject,username,display_name,roles)
            VALUES ('{user}','identity_oidc','receiver','viewer','Viewer',ARRAY['household']);
            INSERT INTO user_sessions(session_id,user_id,identity_plugin_id,access_token_hash,expires_at)
            VALUES ('{uuid.uuid4()}','{user}','identity_oidc',decode('{digest}','hex'),now()+interval '1 hour');
        """)
        return token


def main():
    with Cluster() as source:
        source.launch_portable()
        source.load()
        user, main, owner = source.actors[0]
        archive = export(source.a, owner, large=True)
        assert export(source.b, owner) == archive
        data = inspect(
            archive,
            source.root,
            "user",
            (source.marker, user, owner, "Other viewer", "presence_plugin_id", "tracker"),
        )
        assert len(data["playback_progress"]) == 3
        assert len(data["profiles"]) == 2
        one = export(source.a, owner, main)
        inspect(one, source.root, "profile", ("Evening only", source.other))
        print("Stable multi-chunk exports across replicas, scoped profiles and no account credentials")
        malformed(source, archive, main)
        isolation(source, archive, one)
        revoked_upload(source, one)
    with Cluster() as target:
        target.launch_portable()
        access = target.destination()
        target.sql("UPDATE users SET roles=ARRAY[]::text[]")
        restore(target.b, access, archive, KEEP, expected="permission_denied")
        target.sql("UPDATE users SET roles=ARRAY['household']")
        counts = (sum(map(len, data.values())), 0, 0)
        assert restore(target.b, access, archive, dry=True) == counts
        assert target.sql("SELECT count(*) FROM profiles") == "0"
        assert restore(target.a, access, archive) == counts
        assert export(target.b, access) == archive
        print("Complete, byte-identical archive after restoring into a fresh PostgreSQL cluster")
        for policy in (FAIL, KEEP, PREFER):
            assert restore(target.b, access, archive, policy) == (0, 0, counts[0])
        run(ENGINE, "restart", target.containers["a"])
        wait_for(lambda: get(f"http://{target.a}/readyz")[0] == 200)
        assert export(target.a, access) == archive
        print("All merge policies were idempotent across restart")
        target.primary, target.other, target.show = main, source.other, source.show
        policies(target, archive, counts[0])
        mapping(target, archive)


if __name__ == "__main__":
    main()
