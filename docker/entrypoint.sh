#!/bin/sh
# Container entrypoint. It never downloads market history as a side effect of
# starting the API; an operator may explicitly seed the volume, then it execs
# the bot binary.
#
# /app/past_data is a named docker volume in production (see
# docker-compose.dokploy.yml and dokploy/backend.compose.yml). On the
# an empty volume is normal. Downloading a multi-year dataset during a deploy
# is both surprising and expensive on a transfer-limited VPS.
#
# Set EPOCHALQUANT_SEED_PAST_DATA=1 only for a deliberate one-off bootstrap.

set -e

PAST_DATA_DIR="${EPOCHALQUANT_PAST_DATA_DIR:-/app/past_data}"

if [ "${EPOCHALQUANT_SEED_PAST_DATA:-0}" = "1" ] && [ -z "$(ls -A "$PAST_DATA_DIR" 2>/dev/null)" ]; then
    echo "[entrypoint] $PAST_DATA_DIR is empty; seeding from Binance public data"
    python3 /app/download_past_data.py
    echo "[entrypoint] past_data seed complete"
elif [ "${EPOCHALQUANT_SEED_PAST_DATA:-0}" = "1" ]; then
    echo "[entrypoint] $PAST_DATA_DIR already populated; skipping requested seed"
else
    echo "[entrypoint] past_data seed disabled; no download during container start"
fi

exec "$@"
