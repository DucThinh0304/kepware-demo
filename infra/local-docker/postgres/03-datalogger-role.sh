#!/bin/sh
# Runs once on first start, after 001 + 002. Creates the login Kepware DataLogger uses (ODBC).
# It may only INSERT into telemetry_landing (SELECT too, because some ODBC drivers read table metadata).
set -e

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" <<EOSQL
CREATE ROLE datalogger LOGIN PASSWORD '${DATALOGGER_PASSWORD}';
GRANT CONNECT ON DATABASE ${POSTGRES_DB} TO datalogger;
GRANT USAGE ON SCHEMA public TO datalogger;
GRANT INSERT, SELECT ON telemetry_landing TO datalogger;
GRANT USAGE ON SEQUENCE telemetry_landing_id_seq TO datalogger;
EOSQL
