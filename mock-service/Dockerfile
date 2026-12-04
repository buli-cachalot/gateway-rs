# syntax=docker/dockerfile:1
FROM rust:latest AS builder

WORKDIR /app

COPY Cargo.toml ./
COPY src ./src

RUN cargo build --release --bin mock-service

FROM debian:trixie-slim AS runtime

RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates curl \
    && rm -rf /var/lib/apt/lists/* \
    && useradd -r -u 10002 -s /usr/sbin/nologin mock

COPY --from=builder /app/target/release/mock-service /usr/local/bin/mock-service

USER mock
EXPOSE 9000

ENTRYPOINT ["/usr/local/bin/mock-service"]
