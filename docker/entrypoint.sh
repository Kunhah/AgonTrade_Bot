#!/bin/sh
# Container entrypoint. Seeds the past_data volume on first boot, then
# execs the bot binary.
#
# /app/past_data is a named docker volume in production (see
# docker-compose.dokploy.yml and dokploy/backend.compose.yml). On the
# very first deploy the volume is empty, so we run the Binance public
# data downloader to populate it. Every subsequent deploy sees a
# non-empty volume and skips the download — making redeploys fast.
#
# Disable the auto-seed by setting EPOCHALQUANT_SKIP_PAST_DATA_SEED=1.

set -e

PAST_DATA_DIR="${EPOCHALQUANT_PAST_DATA_DIR:-/app/past_data}"

if [ "${EPOCHALQUANT_SKIP_PAST_DATA_SEED:-0}" = "1" ]; then
    echo "[entrypoint] EPOCHALQUANT_SKIP_PAST_DATA_SEED=1; skipping past_data seed"
elif [ -z "$(ls -A "$PAST_DATA_DIR" 2>/dev/null)" ]; then
    echo "[entrypoint] $PAST_DATA_DIR is empty; seeding from Binance public data"
    python3 /app/download_past_data.py
    echo "[entrypoint] past_data seed complete"
else
    echo "[entrypoint] $PAST_DATA_DIR already populated; skipping download"
fi

exec "$@"
