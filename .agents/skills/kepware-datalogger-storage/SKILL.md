---
name: kepware-datalogger-storage
description: >-
  Reference for the telemetry storage path: Kepware DataLogger (narrow format, Store & Forward)
  -> PostgreSQL telemetry_landing -> Spring TelemetryIngestor -> InfluxDB + alert evaluation, with MQTT
  used only for the live view. Covers invariants, the ingest transaction, late alerts, log markers,
  the 4-asset data-loss demo and its watcher, onboarding into log groups, and which legacy code is
  being removed (edge-relay, MQTT storage path). Use whenever working on telemetry ingestion,
  TelemetryIngestor, telemetry_landing, DataLogger, Store & Forward, DeviceSnapshotCache,
  InfluxDbTelemetryService, live view/MQTT, gap detection, outage testing or the demo.
---

# Telemetry Storage: DataLogger → PostgreSQL → Spring → InfluxDB

Full design: [docs/datalogger-architecture-v6.md](../../../docs/datalogger-architecture-v6.md).
Decision record: [docs/adr/0001-datalogger-storage-path.md](../../../docs/adr/0001-datalogger-storage-path.md).
Demo: [docs/demo-data-loss.md](../../../docs/demo-data-loss.md).

## 1. Priorities

1. **No data loss**, provable on a 3–5 asset demo. This is phase 1.
2. Scale (batch limits, throughput, housekeeping, partitions) comes later (design §11). Don't add it
   unless asked.
3. No new deployable services. No collector, relay or broker-based buffer for storage.

## 2. Flow

```
Kepware DataLogger (narrow, S&F) -> telemetry_landing (append-only)
  -> TelemetryIngestor, every 1 s, ONE transaction:
       SELECT pending rows ORDER BY id FOR UPDATE SKIP LOCKED     (no batch limit in phase 1)
       parse item_id <serial>.<device_name>.Monitored.<tag>       (unknown device -> UNKNOWN_ITEM)
       sort by (device, item_ts); group same (device, item_ts) into one reading batch
       DeviceSnapshotCache.mergeAndGetTransition -> SnapshotRow
       InfluxDbTelemetryService write (synchronous)
          retryable -> ROLLBACK, backoff 0.5 s .. 30 s ; non-retryable 4xx -> dead-letter file
       AlertEvaluationService.evaluate -> alert_events (same transaction; late=true if old)
       UPDATE telemetry_landing SET ingested_at = now()
     COMMIT   (failed commit -> rehydrate alert state from PostgreSQL)

Kepware IoT Gateway -> Mosquitto -> MqttSubscriberService -> live-view cache   (never stored)
```

Landing table (`infra/` SQL script, not JPA): `id bigserial`, `item_id`, `num_value`, `str_value`,
`quality`, `item_ts`, `inserted_at`, `ingested_at` (NULL = pending). Partial index on pending rows.
`datalogger` role has INSERT only. Exact column types and timestamp zone come from spike S1.

## 3. Rules to keep

- InfluxDB is written only by the ingestor. Influx write happens before commit.
- Never catch-and-continue on the storage path: roll back and retry, or dead-letter if unfixable.
- No trigger or constraint on `telemetry_landing` that can reject data. Duplicates are fine
  (Influx overwrites same tags + timestamp; alerts have `uq_alert_events_rule_asset_time`).
- Never delete pending landing rows. Phase 1 deletes no landing rows at all.
- One device = one DataLogger log group. Edit a group only when its Store & Forward is empty.
- Keep today's Influx tag set (`channel`, `device`, `publish_mode`, `serial_number`, `device_type`,
  `device_name`).
- Live-view cache is a separate instance from the ingestor's `DeviceSnapshotCache`.
- Late data raises alerts with `late=true` (`alerts.late-threshold-seconds`, default 60); open/close use
  reading timestamps. Truly stale rows (older than the cache) are stored without alerts and logged
  `INGEST_STALE_NO_ALERT` (open question Q1b).
- Anything outside the project folder (DB roles, running the SQL script, Kepware log groups, Store &
  Forward folder, Mosquitto config, `relay_db`) needs the owner's explicit approval first.

## 4. Log markers

`PIPELINE_STATUS`, `PATH_STATE_CHANGE`, `LANDING_LAG`, `INGEST_BATCH`, `INGEST_LATE_DATA`,
`INGEST_STALE_NO_ALERT`, `INGEST_RETRY`, `DEDUP_SKIPPED`, `UNKNOWN_ITEM`, `SEQ_TRACK`, `SEQ_CONTINUITY`,
`SEQ_RESET`, `GAP_UNRECOVERABLE`, `ALERT_OPENED`, `ALERT_CLOSED`, `ASSET_ONBOARDED`, `HOUSEKEEPING_*`.
Add a new one only together with the design doc (§3.8).

Path states: `LIVE` (MQTT), `LANDING` (DataLogger → PostgreSQL), `INGEST` (PostgreSQL → InfluxDB);
values `HEALTHY`, `DOWN`, `BACKING_UP`, `DRAINING`.

## 5. Demo (phase 1 goal)

- 4 Simulator assets `DEMO01`–`DEMO04` (serial = device name), tags `seq` (`RAMP(1000, 0, 2147483647, 1)`),
  `temperature`, `pressure`. `seq` is the visible reading id; nothing in the storage path depends on it.
- Scenarios: Mosquitto down, Spring down, PostgreSQL down, InfluxDB down (+ optional Kepware restart).
  Each must end with the watcher printing `✔ RECOVERED <asset> <from>..<to>`.
- Watcher: `infra/demo/demo-watch.ps1`, demo-only, runs outside Spring. Parameters
  `-StoreForwardDir`, `-Psql`, `-Assets`; reads `DB_URL`, `DB_USERNAME`, `DB_PASSWORD`,
  `INFLUXDB3_HOST`, `INFLUXDB3_TOKEN`. Only reads; never writes outside `./demo-logs/`.
- Crash flag `demo.crash-point=AFTER_INFLUX` (off by default) for the crash-mid-batch test.

## 6. Legacy code being removed

| Code | When |
|---|---|
| `edge-relay/`, `UpstreamRelayClient`, `UpstreamRelayProperties`, backfill in `GapDetectionBackfillService` (keep detection), onboarding `EDGE_RELAY` branch, `Stage2RelayBackfillExternalTest` | Phase 1, first commit |
| MQTT → `TelemetryProcessingService` → InfluxDB + alerts (manual acks, persistent session) | Phase 4, after cutover. Until then it writes `device_telemetry` and the ingestor writes `device_telemetry_v2` |

Don't extend legacy code. Don't delete phase 4 items early.

## 7. Files and tests

- Reused: `DeviceSnapshotCache`, `DeviceSnapshotHydrator`, `InfluxDbTelemetryService`, `DeadLetterService`,
  `alert/AlertEvaluationService`, `alert/AlertStorageDispatcher`, `MqttSubscriberService` (live only).
- New (phase 1): `TelemetryIngestor`, `PipelineHealthMonitor`, live-view cache, landing SQL script under
  `infra/`, `infra/demo/demo-watch.ps1`.
- Tests on H2 (`.\mvnw.cmd test`): grouping by (device, ts); claim → rollback → re-claim; Influx failure
  rollback; alert rollback + rehydrate; late flag; `UNKNOWN_ITEM`.
