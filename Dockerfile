FROM rust:1.94.1-slim-bookworm AS builder

RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        ca-certificates \
        git \
        libprotobuf-dev \
        protobuf-compiler \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /build

COPY Cargo.toml Cargo.lock rust-toolchain.toml ./
COPY src ./src
COPY configuration ./configuration
COPY tests ./tests

RUN cargo build --release --locked

FROM debian:bookworm-slim

RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/*

COPY --from=builder /build/target/release/chirpstack-iotdb-connector /usr/local/bin/chirpstack-iotdb-connector
COPY configuration/chirpstack-iotdb-integration.toml /etc/chirpstack-iotdb/configuration.toml
COPY LICENSE NOTICE /usr/share/doc/chirpstack-iotdb-connector/

ENTRYPOINT ["chirpstack-iotdb-connector"]
CMD ["--config", "/etc/chirpstack-iotdb/configuration.toml"]
