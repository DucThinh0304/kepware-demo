-- Idempotent landing table DDL for Kepware DataLogger (narrow format, Store & Forward ON).
-- Not managed by Hibernate ddl-auto; apply manually on PostgreSQL with owner approval.
-- shortcut: plain table + batched delete, switch to daily partitions if >50M rows or deletes >1 min

CREATE TABLE IF NOT EXISTS telemetry_landing (
    id           bigserial PRIMARY KEY,
    item_id      text             NOT NULL,   -- <serial>.<device_name>.Monitored.<tag>
    num_value    double precision,
    str_value    text,
    quality      integer,                     -- OPC DA quality (192 = Good, 0 = Bad)
    item_ts      timestamp(3)     NOT NULL,   -- written by DataLogger; zone configured via datalogger.item-ts-zone
    inserted_at  timestamptz      NOT NULL DEFAULT now(),
    ingested_at  timestamptz                  -- NULL = waiting for ingest
);

CREATE INDEX IF NOT EXISTS telemetry_landing_pending
    ON telemetry_landing (id) WHERE ingested_at IS NULL;

CREATE INDEX IF NOT EXISTS telemetry_landing_retention
    ON telemetry_landing (ingested_at) WHERE ingested_at IS NOT NULL;

-- Owner-run role and grant commands (replace password before running):
-- CREATE ROLE datalogger LOGIN PASSWORD '<replace-with-datalogger-password>';
-- GRANT INSERT ON telemetry_landing TO datalogger;
-- GRANT USAGE ON SEQUENCE telemetry_landing_id_seq TO datalogger;
-- Optional if the ODBC driver probes table metadata during setup:
-- GRANT SELECT ON telemetry_landing TO datalogger;
