---
name: kepware-datalogger-storage
description: >-
  Reference for the telemetry storage path: Kepware IoT Gateway -> Mosquitto -> Spring MQTT inbox and
  Kepware DataLogger (Store & Forward) -> PostgreSQL, both into telemetry_landing, deduplicated by
  reading_key and stored once by TelemetryIngestor in InfluxDB, with alerts and the external Mosquitto
  outbox in the same transaction. Covers invariants, the ingest transaction, late alerts, log markers,
  the 4-asset data-loss demo and watcher. Use whenever working on telemetry ingestion, MQTT,
  MqttSubscriberService, TelemetryProcessingService, TelemetryIngestor, telemetry_landing, DataLogger,
  Store & Forward, deduplication, DeviceSnapshotCache, InfluxDbTelemetryService, ExternalMqttBridgeService,
  gap detection, outage testing or the demo.
---

# Telemetry Storage: MQTT + DataLogger → PostgreSQL inbox → Spring → InfluxDB

Design: [docs/datalogger-architecture-v7.md](../../../docs/datalogger-architecture-v7.md).
Decision record: [docs/adr/0001-datalogger-storage-path.md](../../../docs/adr/0001-datalogger-storage-path.md).
Demo: [docs/demo-data-loss.md](../../../docs/demo-data-loss.md).

## 1. Priorities

1. **No data loss**, provable on a 4-asset Kepware Simulator demo. This is phase 1.
2. Scale (batch limits, throughput, housekeeping, partitions) comes later (design §10). Don't add it
   unless asked.
3. No new deployable services, no collector/relay/polling service, no Docker.

## 2. Flow

```
IoT Gateway -> Mosquitto :1883 -> MQTT inbox (MqttSubscriberService + TelemetryProcessingService):
   parse -> one landing row per value (source=MQTT, item_ts = value's own "t") -> COMMIT -> ack
   insert fails -> no ack (broker redelivers); unparseable -> raw dead-letter, ack
   + live-view cache (never writes InfluxDB, never evaluates alerts)

DataLogger (narrow, Store & Forward) -> telemetry_landing (source defaults to DATALOGGER)

TelemetryIngestor, every 1 s, ONE transaction:
   SELECT pending rows inserted > reorder window (2 s) ago ORDER BY id FOR UPDATE SKIP LOCKED
   INSERT INTO reading_key ... ON CONFLICT DO NOTHING RETURNING landing_id    -> first copies
   other rows: duplicate=true, DEDUP_SKIPPED (value differs -> DEDUP_VALUE_MISMATCH)
   parse item_id <serial>.<device_name>.Monitored.<tag>  (unknown -> UNKNOWN_ITEM + unknown-items.jsonl)
   sort by (device, item_ts); group same (device, item_ts) -> ingestorSnapshotCache
   InfluxDbTelemetryService synchronous write (datalogger.influx-table)
      retryable -> ROLLBACK, backoff 0.5 s .. 30 s ; non-retryable 4xx -> telemetry.lp
   AlertEvaluationService.evaluateStrict -> alert_events (late=true if old)
   external_mqtt_outbox rows (snapshots + alerts)
   UPDATE telemetry_landing SET ingested_at = now()
   COMMIT   (failed commit -> rehydrate alert state)

ExternalMqttBridgeService: external_mqtt_outbox -> external Mosquitto :1884
```

SQL: `infra/postgres/001-telemetry-landing.sql` (built) and `002-landing-source-and-dedup.sql`
(`source`, `duplicate`, `reading_key`; to build). Both are run by the owner, never by an agent.

## 3. Rules to keep

- Only the ingestor writes InfluxDB and evaluates alerts. The MQTT inbox (`MqttLandingInbox`) only lands
  rows and updates the live view. Until the phase 3 switch the ingestor writes `device_telemetry_v2`.
- MQTT: `cleanSession=false`, fixed client id, QoS 1, manual ack only after landing commit.
- Never catch-and-continue on the storage path: roll back and retry, or dead-letter if unfixable.
- No trigger or constraint on `telemetry_landing` that a DataLogger insert can hit.
- Never delete pending landing rows; phase 1 deletes nothing.
- One device = one DataLogger log group; edit a group only when its Store & Forward is empty.
- Keep the Influx tag set (`channel`, `device`, `publish_mode`, `serial_number`, `device_type`, `device_name`).
- Late data raises alerts with `late=true`; stale rows older than the cache skip alerts
  (`INGEST_STALE_NO_ALERT`, open question).
- Anything outside the project folder (SQL runs, DB roles, Kepware log groups and IoT Gateway agents,
  Store & Forward folder, Mosquitto configs) needs the owner's explicit approval first.

## 4. Log markers

Built: `PIPELINE_STATUS`, `PATH_STATE_CHANGE`, `LANDING_LAG`, `INGEST_BATCH`, `INGEST_RETRY`,
`INGEST_LATE_DATA`, `INGEST_STALE_NO_ALERT`, `DEDUP_SKIPPED`, `UNKNOWN_ITEM`, `SEQ_TRACK`,
`SEQ_CONTINUITY`, `SEQ_RESET`, `GAP_UNRECOVERABLE`, `ALERT_OPENED`, `ALERT_CLOSED`.
v7: `MQTT_INBOX`, `DEDUP_VALUE_MISMATCH`, `GAP_FILLED`, `OUTBOX_PENDING`.
Path states `MQTT`, `DATALOGGER`, `INGEST`, `EXTERNAL`; values `HEALTHY`, `DOWN`, `BACKING_UP`, `DRAINING`.

## 5. Demo

- Kepware Simulator: `DEMO01`–`DEMO04` (channel = device), scan 500 ms, `seq` =
  `RAMP(1000, 0, 2147483647, 1)`, `temperature` = `SINE(1000, 20, 90, 0.05, 0)`, `pressure`.
  Rule `temperature > 80`.
- Scenarios: Mosquitto, Spring, PostgreSQL, InfluxDB down (+ optional external Mosquitto, Kepware
  restart). Each must end with `✔ RECOVERED <asset> <from>..<to>` and show which path supplied it.
- Watcher `infra/demo/demo-watch.ps1` (outside Spring): `-StoreForwardDir`, `-Psql`, `-Assets`,
  `-InfluxTable`; env `DB_URL`, `DB_USERNAME`, `DB_PASSWORD`, `INFLUXDB3_HOST`, `INFLUXDB3_TOKEN`,
  `INFLUXDB3_DATABASE`. Read-only; writes only `./demo-logs/`.
- Crash flag `demo.crash-point` (`AFTER_INFLUX`, `BEFORE_COMMIT`), off by default.

## 6. Files and tests

- Built: `TelemetryIngestor`, `PipelineHealthMonitor`, `DataLoggerConfig`/`DataLoggerProperties`,
  `DemoProperties`, `ingestorSnapshotCache`, late flag in `AlertEvaluationService`/`AlertEventEntity`.
- Changed by v7: `MqttSubscriberService` + `TelemetryProcessingService` (become the MQTT inbox),
  `TelemetryIngestor` (reorder window, `reading_key`, outbox), `ExternalMqttBridgeService` topics,
  `demo-watch.ps1` (per-path column, external broker check).
- Tests on H2 (`.\mvnw.cmd test`): `TelemetryIngestorTest`, `PipelineHealthMonitorTest`; add MQTT
  insert-then-ack / no-ack-on-failure, cross-source dedup, value mismatch, reorder window, outbox in
  the same transaction, no double alerts.
