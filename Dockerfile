# syntax=docker/dockerfile:1.7
# EpochalQuant Trading Bot Platform Dockerfile
# Trading bots for a new era

FROM rust:1.88.0 as chef

# Pin the toolchain via env so rustup uses the channel that's *already
# installed* in the rust:1.88.0 image, ignoring the rust-toolchain.toml's
# `components = ["rustfmt", "clippy"]` directive. The image ships with
# the minimal profile (only cargo + rust-std + rustc), so honoring the
# toml triggers a clippy/rustfmt download from static.rust-lang.org —
# which has been the source of repeat build failures when that CDN is
# flaky. cargo build/chef does not need clippy or rustfmt.
ENV RUSTUP_TOOLCHAIN=1.88.0

# Cargo network resilience — retry transient HTTP failures (registry
# downloads, git clones) instead of failing the build outright.
# CARGO_HTTP_MULTIPLEXING=false disables HTTP/2 multiplexing, which
# avoids the "stream error received: unspecific protocol error detected"
# class of failures that Cloudflare-fronted CDNs sometimes throw at
# VPS-class IP addresses.
ENV CARGO_NET_RETRY=10
ENV CARGO_HTTP_TIMEOUT=60
ENV CARGO_HTTP_MULTIPLEXING=false

ARG CARGO_INCREMENTAL=0
ENV CARGO_INCREMENTAL=${CARGO_INCREMENTAL} \
    CARGO_PROFILE_RELEASE_DEBUG=0 \
    CARGO_PROFILE_RELEASE_STRIP=symbols

# Install system dependencies
RUN apt-get update && apt-get install -y --no-install-recommends \
    libpq-dev \
    pkg-config \
    protobuf-compiler \
    ca-certificates \
    binutils \
 && update-ca-certificates \
 && rm -rf /var/lib/apt/lists/*

# Set working directory
WORKDIR /app

# Install cargo-chef so dependency compilation can be cached independently.
RUN --mount=type=cache,id=backend-cargo-registry,target=/usr/local/cargo/registry,sharing=locked \
    --mount=type=cache,id=backend-cargo-git,target=/usr/local/cargo/git,sharing=locked \
    cargo install cargo-chef --locked

FROM chef as planner
COPY Cargo.toml Cargo.lock build.rs rust-toolchain.toml rustfmt.toml ./
COPY src ./src
COPY proto ./proto
COPY migrations ./migrations
RUN cargo chef prepare --recipe-path recipe.json

FROM chef as cacher
COPY --from=planner /app/recipe.json recipe.json
RUN --mount=type=cache,id=backend-cargo-registry,target=/usr/local/cargo/registry,sharing=locked \
    --mount=type=cache,id=backend-cargo-git,target=/usr/local/cargo/git,sharing=locked \
    --mount=type=cache,id=backend-target,target=/app/target,sharing=locked \
    cargo chef cook --release --recipe-path recipe.json --bin main

FROM cacher as builder

# Copy only the sources needed to build the main binary.
COPY Cargo.toml Cargo.lock build.rs rust-toolchain.toml rustfmt.toml ./
COPY src ./src
COPY proto ./proto
COPY migrations ./migrations

# Build the application in release mode.
# Note: do NOT run `strip` here. Cargo's release profile already strips
# symbols (see Cargo.toml: strip = "symbols"), and double-stripping a
# Rust binary with this toolchain can produce a binary that links
# cleanly but silently exit(0)s before main() runs. Telegram and Discord
# both hit this; the bot's binary is large enough that double-strip
# didn't corrupt it past usability, but removing the second strip is
# cheap insurance against future regressions.
RUN --mount=type=cache,id=backend-cargo-registry,target=/usr/local/cargo/registry,sharing=locked \
    --mount=type=cache,id=backend-cargo-git,target=/usr/local/cargo/git,sharing=locked \
    --mount=type=cache,id=backend-target,target=/app/target,sharing=locked \
    cargo build --release --bin main \
 && cp /app/target/release/main /app/epochalquant

# Runtime stage
FROM debian:bookworm-slim

# Install runtime dependencies
RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates \
    libpq5 \
    curl \
 && update-ca-certificates \
 && rm -rf /var/lib/apt/lists/*

# Create app user
RUN useradd --system --no-create-home --shell /usr/sbin/nologin epochalquant

# Create app directory
WORKDIR /app

# Copy binary from builder stage
COPY --from=builder --chown=epochalquant:epochalquant /app/epochalquant /app/epochalquant

# Copy migrations
COPY --chown=epochalquant:epochalquant migrations /app/migrations

# Copy past_data CSVs needed by the featured-leaders recompute worker.
# Without these, every kline-loading strategy errors out with
# "no klines for SYMBOL TIMEFRAME" and the dashboard shows 12 error
# cards. ~742MB; set EPOCHALQUANT_PAST_DATA_DIR if you'd rather mount
# them as a volume.
COPY --chown=epochalquant:epochalquant past_data /app/past_data

# Switch to app user
USER epochalquant

# Expose ports (REST + gRPC)
EXPOSE 5000 5001

# Health check
HEALTHCHECK --interval=15s --timeout=5s --start-period=180s --retries=20 \
    CMD curl --fail --silent --show-error --max-time 3 http://127.0.0.1:5000/health || exit 1

# Set environment variables
ENV RUST_LOG=info
ENV PORT=5000
ENV GRPC_PORT=5001
# Tell the featured-leaders recompute worker where past_data CSVs live
# inside the container. Override at deploy time if mounted elsewhere.
ENV EPOCHALQUANT_PAST_DATA_DIR=/app/past_data

# Start the application
CMD ["./epochalquant"]
