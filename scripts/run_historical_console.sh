#!/usr/bin/env zsh
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "$0")/.." && pwd)"
TARGET_DIR="$ROOT_DIR/target-local"
TMP_DIR="$TARGET_DIR/tmp"

mkdir -p "$TMP_DIR"

export TMPDIR="$TMP_DIR"
export CARGO_TARGET_DIR="$TARGET_DIR"

cd "$ROOT_DIR"
exec cargo run --bin historical_console "$@"
