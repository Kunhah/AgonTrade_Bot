# Kairos Trading Bot Platform Dockerfile
# Fortune's Right Moment

FROM rust:1.88 as builder

# Install system dependencies
RUN apt-get update && apt-get install -y \
    libpq-dev \
    pkg-config \
    ca-certificates \
    && rm -rf /var/lib/apt/lists/*

# Update CA certificates
RUN update-ca-certificates

# Set working directory
WORKDIR /app

# Copy dependency files
COPY Cargo.toml Cargo.lock ./

# Copy source code
COPY src ./src
COPY migrations ./migrations

# Build the application in release mode (package name is the default binary)
RUN cargo build --release --bin kairos

# Runtime stage
FROM ubuntu:24.04

# Install runtime dependencies
RUN apt-get update && apt-get install -y \
    ca-certificates \
    libpq5 \
    curl \
    && rm -rf /var/lib/apt/lists/*

# Create app user
RUN useradd -r -s /bin/false kairos

# Create app directory
WORKDIR /app

# Copy binary from builder stage
COPY --from=builder /app/target/release/kairos /app/kairos

# Copy migrations
COPY --from=builder /app/migrations /app/migrations

# Set ownership
RUN chown -R kairos:kairos /app

# Switch to app user
USER kairos

# Expose port
EXPOSE 5000

# Health check
HEALTHCHECK --interval=30s --timeout=3s --start-period=5s --retries=3 \
    CMD curl -f http://localhost:5000/health || exit 1

# Set environment variables
ENV RUST_LOG=info
ENV PORT=5000

# Start the application
CMD ["./kairos"]
