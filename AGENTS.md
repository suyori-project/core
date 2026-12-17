# Repository Instructions (`core`)

## Scope
Core Suyori server (`AGPL-3.0-or-later`): declarative config validation, modular infrastructure traits, canonical 3-domain media graph, 3-way sync engine, SmartView SQL compiler, release ranking and playback negotiation, Watch Together state machine, Public API, and isolated read-only `OpsService`.

## Architectural Rules
- Never add an admin configuration UI or store operational configuration in PostgreSQL.
- Never add FFmpeg or legacy third-party media protocols (`Jellyfin`, `WebDAV`) to `core`; those belong strictly in optional out-of-process repositories (`worker-ffmpeg`, `bridge-*`).
- Keep `Anime` (including anime movies), `Show`, and `Movie` strictly separated.
- Keep domain engines in `suyori-domain` pure and free of network/database I/O so every sync, SmartView, ranking, and Watch Together invariant is exhaustively unit-tested.
- Keep `OpsService` strictly read-only and bindable on its own internal port (`server.ops_listen`).
- Fail fast at startup on schema errors or incompatible HA backend topologies; never log or expose secrets.
- Remain strictly protocol-generic; never reference private repositories, unofficial scrapers, or commercial debrid providers.

## Workflow
- Work on topic branches, run `cargo fmt --all -- --check`, `cargo clippy --workspace --all-targets -- -D warnings`, and `cargo test --workspace --locked`, sign commits (`git commit -S`), and open pull requests against protected `main`.
