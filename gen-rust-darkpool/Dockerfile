# Upgrade base compiler to 1.85 to support 2024 edition ecosystem dependencies cleanly
FROM rust:1.85 AS builder
RUN apt-get update && apt-get install -y cmake librdkafka-dev
WORKDIR /app
COPY . .
RUN cargo build --release

FROM ubuntu:22.04
RUN apt-get update && apt-get install -y librdkafka1 && rm -rf /var/lib/apt/lists/*
COPY --from=builder /app/target/release/gen-rust-darkpool /usr/local/bin/
ENTRYPOINT ["gen-rust-darkpool"]

