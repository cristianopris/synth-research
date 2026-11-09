# syntax=docker/dockerfile:1
FROM rust:1.94-bookworm@sha256:6ae102bdbf528294bc79ad6e1fae682f6f7c2a6e6621506ba959f9685b308a55 AS build
WORKDIR /build
COPY Cargo.toml Cargo.lock ./
COPY src ./src
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/build/target \
    cargo build --release --locked --bins \
    && mkdir -p /out && cp target/release/engine target/release/driver target/release/migrate target/release/check /out/

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates curl && rm -rf /var/lib/apt/lists/*
COPY --from=build /out/ /app/bin/
COPY sql /app/sql
COPY tests /app/tests
WORKDIR /app
ENV PATH=/app/bin:$PATH
ENTRYPOINT ["/bin/sh", "-c", "exec /app/bin/\"$0\" \"$@\""]
