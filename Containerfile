ARG BASE_IMAGE=docker.io/library/debian:trixie-slim
ARG RUST_IMAGE=docker.io/library/rust:1.100-slim-trixie
ARG NODE_IMAGE=docker.io/library/node:22-slim

# ------------------------------------------------------------------------------
# Build Stage: Compile `webui` static SPA bundle on Node 22 Slim
# ------------------------------------------------------------------------------
FROM ${NODE_IMAGE} AS webui-builder

WORKDIR /webui
COPY webui/package.json webui/package-lock.json ./
RUN npm ci
COPY webui ./
RUN npm run build && chmod -R a+rX /webui/dist

# ------------------------------------------------------------------------------
# Build Stage: Compile `btindexer` from source on Debian Trixie + Rust 1.100
# ------------------------------------------------------------------------------
FROM ${RUST_IMAGE} AS builder

RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential \
    pkg-config \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY proto ./proto
COPY crates ./crates

RUN --mount=type=cache,target=/usr/local/cargo/registry,id=btindexer-cargo-registry,sharing=locked \
    --mount=type=cache,target=/usr/local/cargo/git,id=btindexer-cargo-git,sharing=locked \
    --mount=type=cache,target=/src/target,id=btindexer-cargo-target,sharing=locked \
    cargo build --release --locked -p btindexer --bin btindexer \
    && install -m 0755 /src/target/release/btindexer /usr/local/bin/btindexer \
    && strip /usr/local/bin/btindexer

# ------------------------------------------------------------------------------
# Shared Runtime Base: Minimal Debian Trixie Slim (non-root UID/GID 10001)
# ------------------------------------------------------------------------------
FROM ${BASE_IMAGE} AS runtime-base

RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates \
    curl \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd --system --gid 10001 btindexer \
    && useradd --system --uid 10001 --gid btindexer \
        --home-dir /var/lib/btindexer \
        --shell /usr/sbin/nologin \
        btindexer \
    && mkdir -p /var/lib/btindexer /etc/btindexer /run/btindexer \
    && chown -R btindexer:btindexer /var/lib/btindexer /run/btindexer

COPY --from=webui-builder /webui/dist /usr/share/btindexer/webui

WORKDIR /var/lib/btindexer
USER btindexer:btindexer
RUN test -r /usr/share/btindexer/webui/index.html
STOPSIGNAL SIGTERM

ENTRYPOINT ["/usr/local/bin/btindexer"]
CMD ["serve", "--config", "/etc/btindexer/btindexer.textproto"]

# ------------------------------------------------------------------------------
# Target: Host-Built Binary (`podman build --target host-runtime ...`)
# Skips `builder` stage; requires host glibc compatible with `BASE_IMAGE`
# (Debian 13 Trixie / glibc <= 2.41).
# ------------------------------------------------------------------------------
FROM runtime-base AS host-runtime

ARG HOST_BIN=target/release/btindexer
COPY --chmod=0755 ${HOST_BIN} /usr/local/bin/btindexer
RUN /usr/local/bin/btindexer --version

# ------------------------------------------------------------------------------
# Target (default): Multi-Stage Source Build (`podman build ...`)
# ------------------------------------------------------------------------------
FROM runtime-base AS runtime

COPY --from=builder --chmod=0755 /usr/local/bin/btindexer /usr/local/bin/btindexer
RUN /usr/local/bin/btindexer --version
