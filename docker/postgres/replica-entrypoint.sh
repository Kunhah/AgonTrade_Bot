#!/usr/bin/env bash
set -euo pipefail

: "${POSTGRES_REPLICATION_USER:?POSTGRES_REPLICATION_USER must be set}"
: "${POSTGRES_REPLICATION_PASSWORD:?POSTGRES_REPLICATION_PASSWORD must be set}"
: "${POSTGRES_PRIMARY_HOST:?POSTGRES_PRIMARY_HOST must be set}"
: "${POSTGRES_PRIMARY_PORT:=5432}"
: "${POSTGRES_REPLICATION_SLOT:=postgres_replica_slot}"
: "${POSTGRES_REPLICA_APP_NAME:=postgres-replica}"

export PGPASSWORD="${POSTGRES_REPLICATION_PASSWORD}"
PGDATA="${PGDATA:-/var/lib/postgresql/data}"

if [ ! -s "${PGDATA}/PG_VERSION" ]; then
  rm -rf "${PGDATA:?}/"*
  until pg_isready -h "${POSTGRES_PRIMARY_HOST}" -p "${POSTGRES_PRIMARY_PORT}" -U "${POSTGRES_REPLICATION_USER}"; do
    echo "Waiting for primary PostgreSQL at ${POSTGRES_PRIMARY_HOST}:${POSTGRES_PRIMARY_PORT}..."
    sleep 2
  done

  pg_basebackup \
    --pgdata="${PGDATA}" \
    --write-recovery-conf \
    --create-slot \
    --slot="${POSTGRES_REPLICATION_SLOT}" \
    --wal-method=stream \
    --checkpoint=fast \
    --host="${POSTGRES_PRIMARY_HOST}" \
    --port="${POSTGRES_PRIMARY_PORT}" \
    --username="${POSTGRES_REPLICATION_USER}"

  {
    echo "primary_conninfo = 'host=${POSTGRES_PRIMARY_HOST} port=${POSTGRES_PRIMARY_PORT} user=${POSTGRES_REPLICATION_USER} password=${POSTGRES_REPLICATION_PASSWORD} application_name=${POSTGRES_REPLICA_APP_NAME}'"
    echo "primary_slot_name = '${POSTGRES_REPLICATION_SLOT}'"
    echo "hot_standby = on"
    echo "hot_standby_feedback = on"
  } >> "${PGDATA}/postgresql.auto.conf"

  chown -R postgres:postgres "${PGDATA}"
  chmod 700 "${PGDATA}"
fi

exec docker-entrypoint.sh postgres
