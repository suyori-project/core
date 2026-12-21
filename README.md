# Suyori Core

Core server for [Suyori](https://github.com/suyori-project), licensed under `AGPL-3.0-or-later`.

`suyori-core` manages canonical media libraries across anime, shows, and movies, synchronizes watch progress with connected trackers, evaluates declarative catalogs and shelves, coordinates playback through configured plugins, and exposes a separate read-only diagnostics endpoint for operators.

## Getting Started

- Operator setup and configuration schemas: [`suyori-project/docs`](https://github.com/suyori-project/docs)
- API and plugin wire contracts: [`suyori-project/contracts`](https://github.com/suyori-project/contracts)
- Contribution guidelines: [`CONTRIBUTING.md`](https://github.com/suyori-project/.github/blob/main/CONTRIBUTING.md)

## Sessions

Native clients use the bearer token until the deadline in `SessionTokens.expires_at`. Its lifetime is 15 minutes or half of `identity.session_ttl_seconds`, whichever is shorter. Keep the refresh token in the platform credential store. Call `RefreshSession` before the session expires and replace both saved tokens together. Each successful refresh consumes the old refresh token, replaces the browser cookie, and starts a new session interval.

Browsers use an independent HttpOnly cookie for the full session interval. Credentials remain valid until refresh, logout, revocation or expiry.

[SCIM provisioning](docs/scim.md) is optional. Group changes take effect on the next authenticated request. Deactivating or deleting an account revokes all of its sessions, including refresh tokens. Reactivation requires a new sign-in.

## Discovery

Use `ViewService.GetLayout` to list the shelves available to the current profile. `ViewService.EvaluateSmartView` pages through a named view. Catalogs target one media domain. A `mixed` view can place titles from multiple domains side by side. Relations and provider identifiers stay within their original domain.

Catalogs and recommendations can serve their last successful results during a refresh. A degraded shelf identifies stale results. After the configured stale window, the shelf is empty or hidden until its provider recovers.

### Airing calendar

Call `MediaService.GetAiringSchedule` with an inclusive `start_at` and exclusive `end_at` in UTC. The calendar includes known episode air times for Anime and Shows, ordered by time, title ID and episode ID. Filter by one domain or omit it for both. Include an owned `profile_id` to see status and progress for titles in that library. Leave it out for a calendar without personal data. Reuse the same filters with each `next_page_token`.

`library.has_unwatched_aired_episodes` compares progress with regular episodes that have aired. For finished titles, Core uses the total episode count when air dates are missing. A scheduled future episode never counts as aired. The `sequels_you_missed` view follows sequel links within one domain from a completed title or a Watching entry at its finale. It includes released or airing titles that are missing from that profile’s library or marked Plan to Watch.

### Combining providers

Configure `metadata.domain_precedence` per domain. Each field accepts an ordered list of plugin IDs. For example, a Show can use the episode list from one provider and the synopsis and artwork from another.

```yaml
metadata:
  domain_precedence:
    show:
      episodes: [metadata_tvdb, metadata_tmdb]
      synopses: [metadata_tmdb, metadata_tvdb]
      artwork: [metadata_tmdb, metadata_tvdb]
```

Core matches IDs within one domain and uses the first available value for each field. It combines distinct relations and uses the configured order to select their source. A link becomes available when its target has a canonical record. The same policy applies to titles discovered in search, catalogs and tracker imports.

Episode mappings translate regular episodes within their declared ranges. A special keeps its own episode kind. Core fetches episode details on demand and keeps progress counts independent of each tracker's episode numbering. Matching providers can fill missing dates, images, filler and recap markers, and episode IDs. An omitted marker means the classification is unknown.

Episode IDs belong to one episode per domain for IMDb, TMDB, TVDB and AniDB episode mappings. Local episode numbers belong to their parent title. A later refresh cannot transfer an ID to a different episode. If multiple episodes already claim the same ID at upgrade, Core preserves the observations and omits the disputed ID from matching.

## Profiles and tracker sync

An authenticated user can edit their own profile name, preferred languages and default media domain. The role's `multi_profile` and `max_profiles` settings govern profile creation. To remove a default profile, choose another default first.

Core polls linked trackers at `library_sync.poll_interval_seconds`. Use the PostgreSQL lease coordinator for multiple replicas. The PostgreSQL outbox records eligible changes with the library update. If a tracker is unavailable, Core retries with increasing delays. After eight unsuccessful attempts, the change counts as failed. A later edit for the same profile, title and tracker schedules a fresh attempt.

For self-service linking, choose a provider from `ListProfiles.available_trackers`. Register the exact callback with the provider and include the client's origin in `server.cors_allowed_origins`. Complete the callback with the same signed-in profile, provider, redirect URI and single-use state.

With `conflict_policy: manual_review` on a bidirectional tracker, Core compares pending edits to a complete remote snapshot before sending them. Use `ListSyncConflicts` and `ResolveSyncConflict` to choose the local value, the remote value or a non-regressive merge per field. A merge keeps the higher progress count and combines list memberships. Delivery for the title resumes after the last open field is resolved.

Reauthorizing the same tracker account keeps pending changes. Unlinking or switching to a different account handle clears the previous account's queued changes, sync snapshots and open conflicts. Your local library stays in place.

Operators can inspect pending and failed changes by tracker in `OpsService.ListSyncStatuses`. The isolated `/metrics` endpoint exposes the totals as `suyori_pending_outbox_items` and `suyori_failed_outbox_items`.

## Export and restore a library

Use `DataPortabilityService` on the public listener to export one owned profile or all your profiles. The archive includes library notes, lists, watch history, resume positions and playback preferences. Treat it as private. Account credentials, tracker links, active sessions and permission to share playback stay on the original server.

Save the stream as a `.tar.zst` file and verify it with [`suyori verify-export`](https://github.com/suyori-project/cli). Preview a restore with `dry_run` before choosing whether to keep or replace existing records. See the [transfer guide](docs/portability.md) for the stream format, merge rules and limits.

## Browse a profile's files

Set `include_media` on `ListLibraryEntries` to receive canonical details in entry order. Follow `next_page_token` for libraries larger than a page. Core returns up to 200 entries per page.

For a title in that profile's library, pass the player's capabilities as `file_client` to `GetMedia`. The inventory lists compatible direct files from storage in playback preference order. It includes the observed size, container and available modification time. Core uses the same filename hints as playback to check codecs and identify individual episodes. Ambiguous episode matches and files with unknown sizes are omitted.

An empty inventory means no file qualified. An unavailable or incomplete storage listing returns `unavailable`. Listing opens no streams. To start playback, send the same capabilities, media and optional episode to `ResolvePlayback` with the file's `option_id` as `preferred_option_id`. Check `selected_option_id` before serving bytes because storage availability can change.

## Playback and Watch Together

Core tries direct playback first. For incompatible streams, configure a [worker](https://github.com/suyori-project/worker-ffmpeg) in `plugins` with `categories: [playback_transform]`. Its `timeout_ms` must cover probing and startup. Allow the source origin on the worker and set a worker public base URL the player can reach. A delivery policy can permit remuxing, audio conversion and video conversion independently. A worker must advertise each required preservation capability. Clients must call `StopPlaybackSession` when finished to release the source and worker.

When the worker advertises media inspection, Core can check the selected original over HTTP byte ranges. Measured tracks, video size, bit depth and dynamic range refine delivery and ranking. A failed inspection leaves the original hints in place. For the web player (`platform: web` and `player_engine: html5-video`), Core limits H.264 copies to 8 bits even when the player advertises 10-bit playback for other codecs.

Direct streams can include a signed WebVTT index and JPEG sprites when the worker supports standalone previews. Each playback session owns its own preview. Stopping playback, reporting a failure or letting the session expire releases that preview. A missing or late preview leaves playback available.

The [configuration example](https://github.com/suyori-project/contracts/blob/main/examples/v1/config.example.yaml) shows role defaults, `profile_policy_overrides` keyed by profile UUID, and ordered `client_variants`. An explicit profile binding replaces the corresponding role default. Multiple assigned roles share the strictest limits. Unbound profiles use the policy named `default`, a single configured policy, or the shared limits of all policies if there is no default. The first matching client variant may narrow those limits. A disjoint protocol selection denies playback.

Ranking profiles can reject releases by `exclude_tags` or `blocked_groups`. A TV variant can exclude `dv_only`, `truehd` and `dts-hd` while keeping releases with an explicit HDR10 base layer. A client variant retains the profile’s exclusions and can tighten its size and bitrate limits. Use `preferred_audio_languages`, `preferred_subtitle_languages` and `preferred_groups` to favor eligible releases in preference order.

`max_size_bytes` caps the whole release. Set `min_episode_size_bytes` and `max_episode_size_bytes` to compare individual episodes or films. For packs, Core uses an explicit episode range or the known regular episode count for the anime entry or show season. For example, a 40 GB pack of 20 episodes averages 2 GB per episode. Core can estimate bitrate from this size and the episode runtime. A release must have a known value to meet a configured size or bitrate limit. All limits are inclusive.

A profile's `stream_selection_mode` defaults to `AUTO_BEST`. Use `ALWAYS_CHOOSE` to show the options before playback. Both profile update calls preserve the current mode when omitted. To reset it, send `AUTO_BEST`.

Call `ListPlaybackOptions` with the owned profile, title, optional episode and client capabilities to browse ranked releases. This opens no streams, starts no downloads and leaves watch progress and presence unchanged. Releases with the same content identity share a single option per source. `merged_indexer_ids` lists the contributing indexers.

Core searches up to 50 releases per indexer, merges matching identities, then checks availability and release signals in batches of up to 100 unique releases. Direct HTTP URLs go to sources for availability checks. Release analysis receives no payload URIs.

Listing options never starts inspection or preview generation. It can reuse measured track details for the same profile, episode and release. Core caches these observations for the discovery TTL, capped at 15 minutes. Disable reuse by setting that TTL to zero.

Remote discovery results are reused for 180 seconds by default. Set `ranking_profiles.<id>.discovery_cache_ttl_seconds` to zero to disable reuse. Use `bypass_discovery_cache` on a list or resolve request to refresh availability after a failure. Storage listings stay live. To limit a slow search, configure `ranking_profiles.<id>.indexer_budgets.<indexer_id>.timeout_ms`. The shorter of this budget and the plugin deadline applies.

`ResolvePlayback` returns ranked `alternative_options`, including the active `selected_option_id`. Pass an opaque `preferred_option_id` to try that choice first. Core releases unsuccessful sessions before trying the next ranked option. A transformed stream may include chapters, a preview sheet and signed subtitle and font URLs on the worker origin. For tracks without a URL, call `FetchSubtitle`.

Subtitle providers receive the selected episode and title mappings, preferred languages and, when available, a single video basename. Core omits ambiguous filenames and keeps directory names, stream URLs and request headers out of subtitle searches. A storage adapter can supply an OpenSubtitles movie hash as 16 hexadecimal digits in `StorageItem.hashes` under `moviehash`, `opensubtitles`, `opensubtitles_moviehash` or `opensubtitles-moviehash`. If a listing omits the hash and the adapter advertises that algorithm, Core checks the selected item with `StatStorageItem`. Missing or conflicting hashes leave ID and text matching available. Playback and local sidecar tracks remain available during a subtitle provider outage.

If playback fails on the device, call `ReportPlaybackFailure` with the profile, active stream session ID and failure reason. Core releases that session and returns a replacement under `playback`. Each retry skips the earlier failures. When no compatible options remain, the call returns `failed_precondition`. To skip particular choices on a fresh `ResolvePlayback` request, pass `exclude_option_ids`. Keep the preferred option out of this list.

For Cache & Play, choose an option with `acquisition_allowed`. This requires `cached_only: false` and a source supporting asynchronous uncached acquisition for the protocol. Set `preferred_option_id` and `acquire_uncached: true` on `ResolvePlayback`. While queued or caching, wait at least `cache_progress.retry_after_seconds` and repeat the request with `acquisition_session_id` and the same profile, title, episode, option and client. A ready reply includes `primary_stream`. A failed reply ends the request. To cancel early, pass the pending ID to `StopPlaybackSession`. Core also cleans up abandoned requests at `acquisition_expires_at`.

Setting `prewarm_threshold_percent` enables one best-effort hint for the next regular episode. Include the active playback session ID, profile, media and episode in progress reports. A source must advertise prewarming for the selected protocol. Core skips releases with known format or playback limits that conflict with the active device. Stopping playback releases temporary reservations.

For Watch Together, create or join a room through `WatchTogetherService` before connecting to `/ws/watch-together/{room_id}?profile_id={profile_id}`. Set `server.cors_allowed_origins` to the exact browser origins. Browser connections use the session cookie. Native clients can send a bearer header. Send one ProtoJSON `WatchTogetherEnvelope` per text frame. The server sends an initial snapshot, then revisioned events. The host sends sync requests using the last observed revision. Multiple replicas require shared PostgreSQL event and presence backends.

## Notifications and playback sharing

Configure [notification endpoints](https://github.com/suyori-project/plugin-notify-webhook) with `categories: [notifications]`. Core sends `new_episode_aired`, `sync.conflict`, `playback.failed` and `plugin.health_degraded` to endpoints that advertise those events. Messages omit profile IDs, titles, tracker values and stream URLs. A health alert identifies the affected plugin. Core sends one alert per outage until a successful probe confirms recovery.

With notifications enabled, Core records one event per profile and regular episode that airs while the profile is Watching the Anime or Show. Older episodes do not trigger a backlog when a title is added. After a restart, Core checks stored air times for premieres it missed.

PostgreSQL queues each delivery independently. A timeout or rejected delivery retries with backoff, up to eight attempts. A receiver can see the same event again after a restart or lost acknowledgement. Deduplicate by `event_id`. Keep webhook URLs and signing keys on the notification plugin.

For [desktop presence](https://github.com/suyori-project/plugin-presence-discord), configure an endpoint with `categories: [presence]` and bind it to a single profile. Sharing starts off. The owner can choose a destination from `ListProfiles` using `playback_preferences.presence_plugin_id`. Send an explicit empty string to turn it off. An omitted field leaves the current choice unchanged. A newly created profile always starts with sharing off.

Report progress for the active session, media and episode while watching, and report pause and resume changes. Core sends the title, episode and progress only to the selected endpoint after checking its binding. Reports more than 30 seconds old or over 5 seconds ahead of the server clock cannot publish activity. Session stop, expiry, revocation or profile deletion queues a clear. If heartbeats stop for 90 seconds, Core also schedules a clear. Delivery can take longer when the endpoint is offline.

For [NNTP playback](https://github.com/suyori-project/plugin-source-nntp), configure the source and its indexer and allow `usenet_nzb` in the ranking profile. An unsampled release requires `cached_only: false`. Core fetches the selected NZB through its original indexer and rejects empty, mismatched or oversized payloads. The limit is 16 MiB.

## Building and Testing

```bash
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace --locked
```

The Linux integration suite runs two Core containers, PostgreSQL with TLS, a plugin runner and a transform worker. It uses loopback host networking and a separate bridge network for the HTTPS receiver. It needs Docker, Python 3.11+ with `websockets` 15+, OpenSSL, zstd, FFmpeg with libass, libaom, libopus, x264 and x265, Fontconfig, and DejaVu Sans. Run it from the repository root with the Rust toolchain available.

```bash
docker build -t suyori-core:test .
python3 tests/container/run.py
python3 tests/container/portability.py
python3 tests/container/activity.py
python3 tests/container/notifications.py
python3 tests/container/airing.py
python3 tests/container/metadata.py
python3 tests/container/subtitles.py
python3 tests/container/inspection.py
python3 tests/container/features.py
python3 tests/container/options.py
python3 tests/container/runtime.py
```

Set `SUYORI_CLI` to the local `suyori` executable to run the independent archive verification that CI performs. For Podman, set `CONTAINER_ENGINE=podman` and `CORE_IMAGE` to the local image name.
