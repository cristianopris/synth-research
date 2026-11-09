# syntax=docker/dockerfile:1
FROM rust:1.94-bookworm@sha256:6ae102bdbf528294bc79ad6e1fae682f6f7c2a6e6621506ba959f9685b308a55 AS build
WORKDIR /build
COPY Cargo.toml ./
COPY Cargo.lock* ./
COPY src ./src
RUN --mount=type=cache,target=/usr/local/cargo/registry --mount=type=cache,target=/usr/local/cargo/git --mount=type=cache,target=/build/target cargo test --release && cargo build --release && cp target/release/verify /verify && cp Cargo.lock /Cargo.lock
FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates && rm -rf /var/lib/apt/lists/*
COPY --from=build /verify /usr/local/bin/verify
COPY --from=build /Cargo.lock /Cargo.lock
ENTRYPOINT ["/usr/local/bin/verify"]
