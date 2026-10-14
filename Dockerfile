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

# Bound compile parallelism to keep peak RAM in check. The release profile
# uses codegen-units=1 + thin LTO, so a handful of heavy crates compiling
# concurrently can spike past the RAM on smaller build hosts (a 16 GiB box
# OOMs at the default job count = nproc, which is what crashed local builds).
# Capping jobs caps concurrent rustc processes and bounds peak memory:
# verified to peak ~5 GiB for the app build at -j4. Override on bigger hosts:
#   docker build --build-arg CARGO_BUILD_JOBS=8 ...
ARG CARGO_BUILD_JOBS=4
ENV CARGO_BUILD_JOBS=${CARGO_BUILD_JOBS}

ARG CARGO_INCREMENTAL=0
ENV CARGO_INCREMENTAL=${CARGO_INCREMENTAL} \
    CARGO_PROFILE_RELEASE_DEBUG=0 \
    CARGO_PROFILE_RELEASE_STRIP=symbols

# The release profile says codegen-units = 1, which makes LLVM optimize each
# crate on a single core: the backend's lib alone took ~8.5 min of a 15 min
# compile on a 12-core host, with the other cores idle. 16 units (Cargo's own
# default) parallelize that under the same thin LTO for a small runtime cost.
# Pass --build-arg CARGO_CODEGEN_UNITS=1 for the fully serial, max-opt build.
ARG CARGO_CODEGEN_UNITS=16
ENV CARGO_PROFILE_RELEASE_CODEGEN_UNITS=${CARGO_CODEGEN_UNITS}

# Install system dependencies.
# libxmlsec1-dev + libclang-dev are required by the `samael` crate (SAML
# 2.0 SSO): samael's build script shells out to xmlsec1-config for cflags
# and uses bindgen (which needs libclang) to generate FFI bindings.
RUN apt-get update && apt-get install -y --no-install-recommends \
    libpq-dev \
    pkg-config \
    protobuf-compiler \
    ca-certificates \
    binutils \
    libxmlsec1-dev \
    libxmlsec1-openssl \
    libxml2-dev \
    libclang-dev \
    clang \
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
COPY config ./config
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
# `src/web3/chain_config.rs` embeds `config/chains.yaml` via include_str!, so it
# must be present in the build context.
COPY config ./config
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
    cargo build --release --bin main --bin live_collector --bin l2_collector --bin options_surface_collector --bin bybit_l2_collector \
 && cp /app/target/release/main /app/epochalquant \
 && cp /app/target/release/live_collector /app/live_collector \
 && cp /app/target/release/l2_collector /app/l2_collector \
 && cp /app/target/release/options_surface_collector /app/options_surface_collector \
 && cp /app/target/release/bybit_l2_collector /app/bybit_l2_collector

# Runtime stage
FROM debian:bookworm-slim

# Install runtime dependencies.
# python3 + python3-requests support an explicit, operator-requested past_data
# seed. The entrypoint never launches that download during an ordinary deploy.
# They add ~50 MB but keep the ~742 MB historical CSVs out of the image.
RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates \
    libpq5 \
    curl \
    python3 \
    python3-requests \
    libxmlsec1-openssl \
 && update-ca-certificates \
 && rm -rf /var/lib/apt/lists/*

# Create app user
RUN useradd --system --no-create-home --shell /usr/sbin/nologin epochalquant

# Create app directory
WORKDIR /app

# Copy binary from builder stage
COPY --from=builder --chown=epochalquant:epochalquant /app/epochalquant /app/epochalquant

# Forward OI + liquidation collector (run as a separate compose service that
# writes into the shared past_data volume; see docker-compose.dokploy.yml).
COPY --from=builder --chown=epochalquant:epochalquant /app/live_collector /app/live_collector

# L2 order-book + trade collector (maker-side research dataset; separate compose
# service, same shared volume; self-bounding via gzip + distill-then-expire).
COPY --from=builder --chown=epochalquant:epochalquant /app/l2_collector /app/l2_collector
COPY --from=builder --chown=epochalquant:epochalquant /app/options_surface_collector /app/options_surface_collector
# Second venue (Bybit) for cross-venue confirmation; shares the L2 distiller.
COPY --from=builder --chown=epochalquant:epochalquant /app/bybit_l2_collector /app/bybit_l2_collector

# Copy migrations
COPY --chown=epochalquant:epochalquant migrations /app/migrations

# past_data CSVs live in a named docker volume mounted at /app/past_data,
# NOT baked into the image (that used to add ~742MB). The entrypoint only runs
# download_past_data.py when EPOCHALQUANT_SEED_PAST_DATA=1 is explicitly set;
# normal container starts leave an empty volume empty. Volume is declared in
# the compose files.
# Trained chart-reader model (~250KB of JSON). Unlike past_data this IS baked
# into the image: the API refuses every chart-reader request without it, and it
# is small enough that a volume would add operational risk for no size saving.
# Regenerate with `cargo run --release --bin train_chart_reader -- models/chart_reader_model.json`.
COPY --chown=epochalquant:epochalquant models /app/models

COPY --chown=epochalquant:epochalquant download_past_data.py /app/download_past_data.py
COPY --chown=epochalquant:epochalquant docker/entrypoint.sh /usr/local/bin/entrypoint.sh
RUN chmod +x /usr/local/bin/entrypoint.sh \
 && mkdir -p /app/past_data \
 && chown epochalquant:epochalquant /app/past_data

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
# Chart-photo reader model. Unset it to disable the endpoints entirely — they
# return 503 rather than guessing.
ENV CHART_READER_MODEL_PATH=/app/models/chart_reader_model.json

# Entrypoint can explicitly seed /app/past_data, then execs the binary.
ENTRYPOINT ["/usr/local/bin/entrypoint.sh"]
CMD ["./epochalquant"]
