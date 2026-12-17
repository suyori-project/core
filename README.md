# Suyori Core

Core server for [Suyori](https://github.com/suyori-project), licensed under `AGPL-3.0-or-later`.

`suyori-core` manages canonical media libraries across anime, shows, and movies, synchronizes watch progress with connected trackers, evaluates declarative catalogs and shelves, coordinates playback through configured plugins, and exposes a separate read-only diagnostics endpoint for operators.

## Getting Started

- Operator setup and configuration schemas: [`suyori-project/docs`](https://github.com/suyori-project/docs)
- API and plugin wire contracts: [`suyori-project/contracts`](https://github.com/suyori-project/contracts)
- Contribution guidelines: [`CONTRIBUTING.md`](https://github.com/suyori-project/.github/blob/main/CONTRIBUTING.md)

## Building and Testing

```bash
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace --locked
```
