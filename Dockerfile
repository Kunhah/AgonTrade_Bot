# syntax=docker/dockerfile:1.7
# EpochalQuant Trading Bot Platform Dockerfile
# Trading bots for a new era

FROM rust:1.88.0 as chef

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

# Build the application in release mode
RUN --mount=type=cache,id=backend-cargo-registry,target=/usr/local/cargo/registry,sharing=locked \
    --mount=type=cache,id=backend-cargo-git,target=/usr/local/cargo/git,sharing=locked \
    --mount=type=cache,id=backend-target,target=/app/target,sharing=locked \
    cargo build --release --bin main \
 && cp /app/target/release/main /app/epochalquant \
 && (strip /app/epochalquant || true)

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

# Switch to app user
USER epochalquant

# Expose ports (REST + gRPC)
EXPOSE 5000 5001

# Health check
HEALTHCHECK --interval=30s --timeout=3s --start-period=5s --retries=3 \
    CMD curl -f http://localhost:5000/health || exit 1

# Set environment variables
ENV RUST_LOG=info
ENV PORT=5000
ENV GRPC_PORT=5001

# Start the application
CMD ["./epochalquant"]
