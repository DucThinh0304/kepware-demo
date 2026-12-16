-- v7: two paths into one inbox (docs/datalogger-architecture-v7.md §4.1).
-- Idempotent: safe to run more than once. Apply AFTER 001-telemetry-landing.sql.
-- Not managed by Hibernate ddl-auto; apply manually on PostgreSQL with owner approval,
-- connected as the role that owns telemetry_landing (the Spring app role, not `datalogger`).
--
-- Who writes what:
--   telemetry_landing.source     MQTT inbox writes 'MQTT'; DataLogger never names it, so it gets the default.
--   telemetry_landing.duplicate  set only by TelemetryIngestor (NULL until ingested).
--   reading_key                  written only by TelemetryIngestor; first copy of (item_id, item_ts) wins.
--
-- Rule kept: no trigger and no constraint that a DataLogger insert can hit. Both new landing columns
-- are either defaulted or nullable, and reading_key is never touched by DataLogger.

-- Constant default: metadata-only change on PostgreSQL 11+, no table rewrite.
ALTER TABLE telemetry_landing ADD COLUMN IF NOT EXISTS source    text NOT NULL DEFAULT 'DATALOGGER'; -- 'MQTT' | 'DATALOGGER'
ALTER TABLE telemetry_landing ADD COLUMN IF NOT EXISTS duplicate boolean;                          -- set by the ingestor

CREATE TABLE IF NOT EXISTS reading_key (
    item_id    text         NOT NULL,   -- <serial>.<device_name>.Monitored.<tag>, same on both paths
    item_ts    timestamp(3) NOT NULL,   -- the reading's own Kepware timestamp, zone per datalogger.item-ts-zone
    source     text         NOT NULL,   -- path of the copy that was stored ('MQTT' | 'DATALOGGER')
    landing_id bigint       NOT NULL,   -- telemetry_landing.id of the stored copy
    PRIMARY KEY (item_id, item_ts)
);
-- shortcut: reading_key is never cleaned in phase 1, add retention with landing housekeeping (v7 §10)

-- Rows already ingested before this script ran keep duplicate = NULL; queries use `duplicate IS NOT TRUE`.

-- The `datalogger` role needs nothing new: it still only INSERTs into telemetry_landing (see 001).
-- Do NOT grant it anything on reading_key.

-- Owner-run checks after applying:
-- SELECT column_name, data_type, column_default, is_nullable
--   FROM information_schema.columns WHERE table_name = 'telemetry_landing' ORDER BY ordinal_position;
-- SELECT count(*) FROM reading_key;
