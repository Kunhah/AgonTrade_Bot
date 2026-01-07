#!/bin/bash

# Kairos Trading Bot Platform Startup Script
# Fortune's Right Moment

echo "🚀 Starting Kairos Trading Bot Platform"
echo "   Fortune's Right Moment"
echo ""

# Check if database URL is set
if [ -z "$DATABASE_URL" ]; then
    echo "⚠️  DATABASE_URL not set, using default PostgreSQL connection"
    export DATABASE_URL="postgresql://${PGUSER}:${PGPASSWORD}@${PGHOST}:${PGPORT}/${PGDATABASE}"
fi

# Require explicit admin credential configuration
if [ -z "$KAIROS_MASTER_PASSWORD_HASH" ]; then
    echo "❌ KAIROS_MASTER_PASSWORD_HASH must be set to start the server."
    exit 1
fi

# Run database migrations first (when SQLx is ready)
echo "📊 Database connection configured..."

# Build the application
echo "🔧 Building Kairos platform..."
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
