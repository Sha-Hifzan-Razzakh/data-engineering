#!/usr/bin/env bash
# Runs once, on the first start of a fresh Postgres volume (docker-entrypoint-initdb.d).
# Creates the CDC role, the src schema (migrations use IF NOT EXISTS) and the publication
# Debezium reads. Tables created later in src join the publication automatically.
set -euo pipefail
psql -v ON_ERROR_STOP=1 \
     -v debezium_password="${DEBEZIUM_PASSWORD:-debezium}" \
     --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" <<'SQL'
SELECT format('CREATE ROLE debezium WITH LOGIN REPLICATION PASSWORD %L', :'debezium_password')
WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'debezium') \gexec
CREATE SCHEMA IF NOT EXISTS src;
GRANT USAGE ON SCHEMA src TO debezium;
GRANT SELECT ON ALL TABLES IN SCHEMA src TO debezium;
ALTER DEFAULT PRIVILEGES IN SCHEMA src GRANT SELECT ON TABLES TO debezium;
SELECT 'CREATE PUBLICATION e1bank_pub FOR TABLES IN SCHEMA src'
WHERE NOT EXISTS (SELECT 1 FROM pg_publication WHERE pubname = 'e1bank_pub') \gexec
SQL
