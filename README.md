# Suyori Core

Core server for [Suyori](https://github.com/suyori-project), licensed under `AGPL-3.0-or-later`.

`suyori-core` manages canonical media libraries across anime, shows, and movies, synchronizes watch progress with connected trackers, evaluates declarative catalogs and shelves, coordinates playback through configured plugins, and exposes a separate read-only diagnostics endpoint for operators.

## Getting Started

- Operator setup and configuration schemas: [`suyori-project/docs`](https://github.com/suyori-project/docs)
- API and plugin wire contracts: [`suyori-project/contracts`](https://github.com/suyori-project/contracts)
- Contribution guidelines: [`CONTRIBUTING.md`](https://github.com/suyori-project/.github/blob/main/CONTRIBUTING.md)

## Playback and Watch Together

Core tries direct playback first. For incompatible streams, configure a [worker](https://github.com/suyori-project/worker-ffmpeg) in `plugins` with `categories: [playback_transform]`. Its `timeout_ms` must cover probing and startup. Allow the source origin on the worker and set a worker public base URL the player can reach. A delivery policy can permit remuxing, audio conversion and video conversion independently. A worker must advertise each required preservation capability. Clients must call `StopPlaybackSession` when finished to release the source and worker.

For Watch Together, create or join a room through `WatchTogetherService` before connecting to `/ws/watch-together/{room_id}?profile_id={profile_id}`. Set `server.cors_allowed_origins` to the exact browser origins. Browser connections use the session cookie. Native clients can send a bearer header. Send one ProtoJSON `WatchTogetherEnvelope` per text frame. The server sends an initial snapshot, then revisioned events. The host sends sync requests using the last observed revision. Multiple replicas require shared PostgreSQL event and presence backends.

## Building and Testing

```bash
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace --locked
```

The Linux integration suite runs two Core containers, PostgreSQL with TLS, a plugin runner and a transform worker. It uses loopback host networking and needs Docker, Python 3.11+ with `websockets` 15+, OpenSSL, FFmpeg with libass, and a system font. Run it from the repository root with the Rust toolchain available.

```bash
docker build -t suyori-core:test .
python3 tests/container/run.py
```

For Podman, set `CONTAINER_ENGINE=podman` and `CORE_IMAGE` to the local image name.
