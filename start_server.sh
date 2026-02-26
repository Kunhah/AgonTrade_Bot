#!/bin/bash

# EpochalQuant Trading Bot Platform Startup Script
# Trading bots for a new era

echo "🚀 Starting EpochalQuant Trading Bot Platform"
echo "   Trading bots for a new era"
echo ""

# Check if Postgres database URL is set
if [ -z "$POSTGRES_DATABASE_URL" ]; then
    if [ -n "$DATABASE_URL" ]; then
        echo "⚠️  POSTGRES_DATABASE_URL not set, using DATABASE_URL fallback"
        export POSTGRES_DATABASE_URL="$DATABASE_URL"
    else
        echo "⚠️  POSTGRES_DATABASE_URL not set, using default PostgreSQL connection"
        export POSTGRES_DATABASE_URL="postgresql://${PGUSER}:${PGPASSWORD}@${PGHOST}:${PGPORT}/${PGDATABASE}"
    fi
fi

# Require explicit admin credential configuration
if [ -z "$EPOCHALQUANT_MASTER_PASSWORD_HASH" ]; then
    echo "❌ EPOCHALQUANT_MASTER_PASSWORD_HASH must be set to start the server."
    exit 1
fi

# Run database migrations first (when SQLx is ready)
echo "📊 Database connection configured..."

# Build the application
echo "🔧 Building EpochalQuant platform..."
cargo build --release --bin main

if [ $? -eq 0 ]; then
    echo "✅ Build successful!"
    
    # Start the server
    echo "🌐 Starting server on port 5000..."
    echo ""
    ./target/release/main
else
    echo "❌ Build failed. Check compilation errors above."
    exit 1
fi
