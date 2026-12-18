FROM rust:1-slim-bookworm AS builder
RUN apt-get update && apt-get install -y --no-install-recommends \
    cmake \
    pkg-config \
    build-essential \
    ca-certificates \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /src
COPY . .
RUN cargo build --release --locked --bin suyori-core

# Minimal runtime image — zero FFmpeg dependency by design.
FROM gcr.io/distroless/cc-debian12:nonroot
COPY --from=builder /src/target/release/suyori-core /usr/local/bin/suyori-core
USER 65532:65532
EXPOSE 8080 9090
ENTRYPOINT ["/usr/local/bin/suyori-core"]
