# syntax=docker/dockerfile:1

# Published flavors are built from the named final stages: bookworm, slim,
# and alpine. The unqualified image uses the final `default` stage, which
# intentionally aliases slim.
# The official builder images can lag the pinned compiler release.
ARG RUST_IMAGE_VERSION=1.99.0
ARG KIT_RUST_VERSION=1.101.0
ARG DEBIAN_SUITE=bookworm
ARG ALPINE_VERSION=3.23
# Release jobs select musl-cross on amd64 and arm64. Other platforms keep
# the toolchain and target triple supplied by the Alpine Rust image.
ARG MUSL_BUILDER=musl-native
ARG VERSION=source
ARG REVISION=unknown
# Container images are headless and omit the terminal client.
ARG CARGO_ARGS="--no-default-features"

FROM rust:${RUST_IMAGE_VERSION}-slim-${DEBIAN_SUITE} AS rust-gnu
ARG KIT_RUST_VERSION
RUN rustup toolchain install "$KIT_RUST_VERSION" --profile minimal --no-self-update --default \
    && test "$(rustc --version | cut -d " " -f 2)" = "$KIT_RUST_VERSION"

FROM rust-gnu AS builder-gnu

RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        build-essential \
        cmake \
        pkg-config \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /src
ARG TARGETARCH
ARG CARGO_ARGS

COPY Cargo.toml Cargo.lock install.sh ./
COPY crates ./crates
COPY src ./src
COPY docs/user ./docs/user
COPY docs/reference ./docs/reference

# Reclaim old hashed artifacts before a persistent target exceeds its disk budget.
RUN --mount=type=cache,id=kit-cargo-registry,sharing=locked,target=/usr/local/cargo/registry \
    --mount=type=cache,id=kit-gnu-target-${TARGETARCH},sharing=locked,target=/src/target \
    if [ "$(du -sm target | cut -f1)" -gt 8192 ]; then cargo clean --release; fi \
    && cargo build --locked --release --bin kit $CARGO_ARGS \
    && strip --strip-unneeded target/release/kit \
    && cp target/release/kit /kit

FROM alpine:${ALPINE_VERSION} AS alpine-base

RUN apk add --no-cache ca-certificates git libstdc++ \
    && addgroup -S -g 1000 kit \
    && adduser -S -D -u 1000 -G kit -h /home/kit -s /bin/sh kit \
    && mkdir -p /workspace \
    && chown kit:kit /workspace

FROM rust:${RUST_IMAGE_VERSION}-alpine${ALPINE_VERSION} AS musl-native
ARG KIT_RUST_VERSION
RUN rustup toolchain install "$KIT_RUST_VERSION" --profile minimal --no-self-update --default \
    && test "$(rustc --version | cut -d " " -f 2)" = "$KIT_RUST_VERSION"
RUN apk add --no-cache build-base cmake jemalloc linux-headers perl pkgconf
ENV RUSTFLAGS="-C target-feature=-crt-static" LD_PRELOAD=/usr/lib/libjemalloc.so.2

# Run the compiler on glibc but target Alpine's dynamic musl ABI. The GCC
# runtime used for unwinding must come from Alpine, not the Debian host.
FROM rust-gnu AS musl-cross

COPY --from=alpine-base /usr/lib/libgcc_s.so.1 /tmp/libgcc_s.so.1
RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        build-essential cmake linux-libc-dev musl-tools perl pkg-config \
    && rm -rf /var/lib/apt/lists/* \
    && arch=$(uname -m) \
    && rustup target add "$arch-unknown-linux-musl" \
    && mv /tmp/libgcc_s.so.1 "/usr/lib/$arch-linux-musl/" \
    && ln -s /usr/include/linux /usr/include/asm-generic \
        "/usr/include/$arch-linux-gnu/asm" "/usr/include/$arch-linux-musl/"

ENV RUSTFLAGS="-C target-feature=-crt-static -C linker=musl-gcc" \
    TARGET_CC=musl-gcc

FROM ${MUSL_BUILDER} AS builder-musl
ARG MUSL_BUILDER
WORKDIR /src
ARG TARGETARCH
ARG CARGO_ARGS

COPY Cargo.toml Cargo.lock install.sh ./
COPY crates ./crates
COPY src ./src
COPY docs/user ./docs/user
COPY docs/reference ./docs/reference

# Explicit --target separates host tools from target artifacts. Bound both.
RUN --mount=type=cache,id=kit-cargo-registry,sharing=locked,target=/usr/local/cargo/registry \
    --mount=type=cache,id=kit-${MUSL_BUILDER}-target-${TARGETARCH},sharing=locked,target=/src/target \
    target=$(rustc --print host-tuple | sed 's/-gnu$/-musl/') \
    && if [ "$(du -sm target | cut -f1)" -gt 8192 ]; then \
        rm -rf target/release "target/$target/release"; \
    fi \
    && cargo build --target "$target" --locked --release --bin kit $CARGO_ARGS \
    && strip --strip-unneeded "target/$target/release/kit" \
    && cp "target/$target/release/kit" /kit \
    && readelf -l /kit | grep -F '/lib/ld-musl-'

FROM debian:${DEBIAN_SUITE} AS bookworm

ARG VERSION
ARG REVISION
LABEL org.opencontainers.image.title="Kit" \
      org.opencontainers.image.description="Headless coding agent runtime" \
      org.opencontainers.image.source="https://github.com/speakeasy-api/kit" \
      org.opencontainers.image.url="https://github.com/speakeasy-api/kit" \
      org.opencontainers.image.documentation="https://github.com/speakeasy-api/kit#readme" \
      org.opencontainers.image.version="${VERSION}" \
      org.opencontainers.image.revision="${REVISION}"

RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates git libstdc++6 \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd --gid 1000 kit \
    && useradd --uid 1000 --gid 1000 --create-home --no-log-init --shell /bin/sh kit \
    && mkdir -p /workspace \
    && chown kit:kit /workspace

COPY --from=builder-gnu /kit /usr/local/bin/kit
RUN /usr/local/bin/kit --version
COPY LICENSE THIRD_PARTY_NOTICES.md /usr/share/doc/kit/
COPY third_party/licenses /usr/share/doc/kit/third_party/licenses

ENV HOME=/home/kit
WORKDIR /workspace
USER kit

EXPOSE 8081
STOPSIGNAL SIGTERM
ENTRYPOINT ["/usr/local/bin/kit"]
CMD ["--help"]

FROM debian:${DEBIAN_SUITE}-slim AS slim

ARG VERSION
ARG REVISION
LABEL org.opencontainers.image.title="Kit" \
      org.opencontainers.image.description="Headless coding agent runtime" \
      org.opencontainers.image.source="https://github.com/speakeasy-api/kit" \
      org.opencontainers.image.url="https://github.com/speakeasy-api/kit" \
      org.opencontainers.image.documentation="https://github.com/speakeasy-api/kit#readme" \
      org.opencontainers.image.version="${VERSION}" \
      org.opencontainers.image.revision="${REVISION}"

RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates git libstdc++6 \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd --gid 1000 kit \
    && useradd --uid 1000 --gid 1000 --create-home --no-log-init --shell /bin/sh kit \
    && mkdir -p /workspace \
    && chown kit:kit /workspace

COPY --from=builder-gnu /kit /usr/local/bin/kit
RUN /usr/local/bin/kit --version
COPY LICENSE THIRD_PARTY_NOTICES.md /usr/share/doc/kit/
COPY third_party/licenses /usr/share/doc/kit/third_party/licenses

ENV HOME=/home/kit
WORKDIR /workspace
USER kit

# Remote ACP examples conventionally bind this port. Kit does not open a
# listener unless the selected command asks it to.
EXPOSE 8081
STOPSIGNAL SIGTERM
ENTRYPOINT ["/usr/local/bin/kit"]
CMD ["--help"]

FROM alpine-base AS alpine

ARG VERSION
ARG REVISION
LABEL org.opencontainers.image.title="Kit" \
      org.opencontainers.image.description="Headless coding agent runtime" \
      org.opencontainers.image.source="https://github.com/speakeasy-api/kit" \
      org.opencontainers.image.url="https://github.com/speakeasy-api/kit" \
      org.opencontainers.image.documentation="https://github.com/speakeasy-api/kit#readme" \
      org.opencontainers.image.version="${VERSION}" \
      org.opencontainers.image.revision="${REVISION}"

COPY --from=builder-musl /kit /usr/local/bin/kit
RUN /usr/local/bin/kit --version
COPY LICENSE THIRD_PARTY_NOTICES.md /usr/share/doc/kit/
COPY third_party/licenses /usr/share/doc/kit/third_party/licenses

ENV HOME=/home/kit
WORKDIR /workspace
USER kit

EXPOSE 8081
STOPSIGNAL SIGTERM
ENTRYPOINT ["/usr/local/bin/kit"]
CMD ["--help"]

# Keep the unqualified image on the conservative glibc/slim flavor.
FROM slim AS default
