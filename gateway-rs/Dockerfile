# syntax=docker/dockerfile:1
FROM rust:latest AS builder

WORKDIR /app

COPY Cargo.toml Cargo.lock ./
COPY migrations ./migrations
COPY crates ./crates

RUN cargo build --release --bin gateway-server

FROM debian:trixie-slim AS runtime

RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates curl \
    && rm -rf /var/lib/apt/lists/* \
    && useradd -r -u 10001 -s /usr/sbin/nologin gateway

COPY --from=builder /app/target/release/gateway-server /usr/local/bin/gateway-server

USER gateway
EXPOSE 8080 8081

ENTRYPOINT ["/usr/local/bin/gateway-server"]
