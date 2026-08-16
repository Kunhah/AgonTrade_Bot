#!/usr/bin/env bash
set -euo pipefail

REPLICATION_USER="${POSTGRES_REPLICATION_USER:-replicator}"
REPLICATION_PASSWORD="${POSTGRES_REPLICATION_PASSWORD:-replicator_password}"

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" <<SQL
DO \$\$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = '${REPLICATION_USER}') THEN
        EXECUTE format(
            'CREATE ROLE %I WITH REPLICATION LOGIN PASSWORD %L',
            '${REPLICATION_USER}',
            '${REPLICATION_PASSWORD}'
        );
    ELSE
        EXECUTE format(
            'ALTER ROLE %I WITH REPLICATION LOGIN PASSWORD %L',
            '${REPLICATION_USER}',
            '${REPLICATION_PASSWORD}'
        );
    END IF;
END
\$\$;
SQL

cat <<EOF >> "${PGDATA}/pg_hba.conf"
host replication ${REPLICATION_USER} 0.0.0.0/0 scram-sha-256
host all ${REPLICATION_USER} 0.0.0.0/0 scram-sha-256
EOF
