# syntax=docker/dockerfile:1
ARG POSTGRES_RUNTIME_IMAGE=postgres:18.3@sha256:7e32e9833a6fb1c92c32552794cb6ed569d51b445a54907d35fc112ef39684db
FROM rust:1.94-bookworm@sha256:6ae102bdbf528294bc79ad6e1fae682f6f7c2a6e6621506ba959f9685b308a55 AS build
RUN apt-get update && apt-get install -y --no-install-recommends libpq-dev && rm -rf /var/lib/apt/lists/*
WORKDIR /build
COPY Cargo.toml Cargo.lock ./
COPY src ./src
COPY migrations ./migrations
RUN --mount=type=cache,target=/usr/local/cargo/registry --mount=type=cache,target=/usr/local/cargo/git --mount=type=cache,target=/build/target cargo build --release --locked --bins && mkdir /out && cp target/release/api target/release/worker target/release/admin target/release/bench /out/
FROM postgres:18.3@sha256:7e32e9833a6fb1c92c32552794cb6ed569d51b445a54907d35fc112ef39684db AS postgres_build
RUN apt-get update && apt-get install -y --no-install-recommends build-essential bison flex pkg-config gettext curl ca-certificates libreadline-dev zlib1g-dev libssl-dev libicu-dev uuid-dev libxml2-dev libxslt1-dev liblz4-dev libzstd-dev libpam0g-dev libkrb5-dev libldap2-dev tcl-dev libperl-dev python3-dev libcurl4-openssl-dev libnuma-dev liburing-dev libsystemd-dev libselinux1-dev llvm-19-dev clang-19 systemtap-sdt-dev && rm -rf /var/lib/apt/lists/*
WORKDIR /build
RUN curl --fail --location --output postgres.tar.bz2 https://ftp.postgresql.org/pub/source/v18.3/postgresql-18.3.tar.bz2 && echo 'd95663fbbf3a80f81a9d98d895266bdcb74ba274bcc04ef6d76630a72dee016f  postgres.tar.bz2' | sha256sum --check && tar -xf postgres.tar.bz2
WORKDIR /build/postgresql-18.3
# Retain official image server features. Prefix isolates matching binaries/extensions
# from distribution packages; no existing8KiB server files or volumes are replaced.
RUN ./configure --prefix=/opt/postgres16k --with-blocksize=16 --with-pgport=5432 --with-system-tzdata=/usr/share/zoneinfo --with-openssl --with-icu --with-uuid=e2fs --with-libxml --with-libxslt --with-lz4 --with-zstd --with-pam --with-gssapi --with-ldap --with-tcl --with-perl --with-python --with-libcurl --with-libnuma --with-liburing --with-systemd --with-selinux --with-llvm LLVM_CONFIG=/usr/bin/llvm-config-19 CLANG=/usr/bin/clang-19 --enable-nls --enable-thread-safety --enable-debug --disable-rpath --enable-dtrace CFLAGS='-O2 -fstack-protector-strong -fstack-clash-protection -Wformat -Werror=format-security' LDFLAGS='-Wl,-z,relro -Wl,-z,now' && make -j4 world-bin && make install-world-bin
FROM ${POSTGRES_RUNTIME_IMAGE}
COPY --from=postgres_build /opt/postgres16k /opt/postgres16k
RUN sed -ri "s!^#?listen_addresses[[:space:]]*=.*!listen_addresses = '*'!" /opt/postgres16k/share/postgresql.conf.sample
ENV PATH=/opt/postgres16k/bin:$PATH
ENV LD_LIBRARY_PATH=/opt/postgres16k/lib
RUN apt-get update && apt-get install -y --no-install-recommends openssl curl ca-certificates libpq5 && rm -rf /var/lib/apt/lists/*
COPY --from=build /out/ /app/bin/
COPY migrations /app/migrations
COPY scripts/container /app/scripts
COPY config /app/config
COPY SPEC.txt /app/SPEC.txt
WORKDIR /app
ENTRYPOINT ["/app/scripts/entrypoint.sh"]
