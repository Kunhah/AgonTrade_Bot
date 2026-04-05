# EpochalQuant Trading Bot Platform Dockerfile
# Trading bots for a new era

FROM rust:1.88.0 as chef

# Install system dependencies
RUN apt-get update && apt-get install -y \
    libpq-dev \
    pkg-config \
    protobuf-compiler \
    ca-certificates \
    && rm -rf /var/lib/apt/lists/*

# Update CA certificates
RUN update-ca-certificates

# Set working directory
WORKDIR /app

# Install cargo-chef so dependency compilation can be cached independently.
RUN cargo install cargo-chef --locked

FROM chef as planner
COPY Cargo.toml Cargo.lock build.rs rust-toolchain.toml rustfmt.toml ./
COPY src ./src
COPY proto ./proto
COPY migrations ./migrations
RUN cargo chef prepare --recipe-path recipe.json

FROM chef as cacher
COPY --from=planner /app/recipe.json recipe.json
RUN cargo chef cook --release --recipe-path recipe.json --bin main

FROM cacher as builder

# Copy only the sources needed to build the main binary.
COPY Cargo.toml Cargo.lock build.rs rust-toolchain.toml rustfmt.toml ./
COPY src ./src
COPY proto ./proto
COPY migrations ./migrations

# Build the application in release mode
RUN cargo build --release --bin main \
    && cp /app/target/release/main /app/epochalquant

# Runtime stage
FROM ubuntu:24.04

# Install runtime dependencies
RUN apt-get update && apt-get install -y \
    ca-certificates \
    libpq5 \
    curl \
    && rm -rf /var/lib/apt/lists/*

# Create app user
RUN useradd -r -s /bin/false epochalquant

# Create app directory
WORKDIR /app

# Copy binary from builder stage
COPY --from=builder /app/epochalquant /app/epochalquant

# Copy migrations
COPY migrations /app/migrations

# Set ownership
RUN chown -R epochalquant:epochalquant /app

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
