# Third-Party Notices

`suyori-project/core` is licensed under `AGPL-3.0-or-later`.

Key upstream dependencies (audited via `deny.toml` and `cargo-deny` in CI):
- `suyori-contracts` (`MIT OR Apache-2.0`) — Generated Protobuf and ConnectRPC v1 contracts
- `connectrpc`, `buffa`, `buffa-types` (`Apache-2.0`) — ConnectRPC runtime and Protobuf engine
- `tokio`, `tokio-stream`, `hyper`, `tower`, `http` (`MIT`) — Async runtime and HTTP/2 stack
- `axum`, `tokio-tungstenite`, `tungstenite` (`MIT`, `MIT OR Apache-2.0`) — HTTP and WebSocket transport
- `futures-util` (`MIT OR Apache-2.0`) — Bounded concurrent stream processing
- `sqlx` (`MIT OR Apache-2.0`) — Async PostgreSQL driver and migrations
- `regex` (`MIT OR Apache-2.0`) — Release filename parsing
- `jsonschema` (`MIT`) — Draft 2020-12 JSON Schema validation
- `serde`, `serde_json`, `serde_norway`, `time`, `uuid`, `sha2`, `thiserror`, `tracing`, `prometheus-client`, `tar`, `zstd` (`MIT`, `Apache-2.0`, `BSD-3-Clause`)
