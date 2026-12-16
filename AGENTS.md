# AGENTS.md

Notes for AI agents and new contributors. Read before changing anything on the telemetry or alert path.

## Direction (read first)

Telemetry travels **two independent paths into one PostgreSQL inbox**:
**Kepware IoT Gateway → Mosquitto → Spring** (the main, demonstrated path) and **Kepware DataLogger with
Store & Forward → PostgreSQL** (the safety net that fills anything the MQTT path loses). Spring's
`TelemetryIngestor` stores each reading once in InfluxDB and forwards to a separate (external) Mosquitto.

- Design: [docs/datalogger-architecture-v7.md](docs/datalogger-architecture-v7.md).
  Why: [docs/adr/0001-datalogger-storage-path.md](docs/adr/0001-datalogger-storage-path.md).
- Demo (the current priority): [docs/demo-data-loss.md](docs/demo-data-loss.md). **Demo first**: prove
  no data loss on 4 Kepware Simulator assets. Scale work (batch limits, throughput, housekeeping,
  partitions) is deliberately postponed; don't add it unless asked.
- Do **not** propose or build another collector, relay or polling service. New logic goes into classes
  in this Spring Boot app; no new deployable services. No Docker in the design or on the demo machine.
  Exception, **temporary**: `infra/local-docker/` runs the infrastructure in Docker on a dev machine to
  finish the demo there. Delete it once the demo works, and replace it with a manual setup guide for the demo
  machine. Don't build on it.

## Product promise: no data loss

The app promises **data loss prevention** for telemetry and alerts. Treat it as a hard requirement:

- Never add a path that silently drops, overwrites or skips data (drop-oldest queues, catch-and-log
  without retry, "best effort" writes) without the owner's explicit approval.
- When a trade-off between availability and data safety comes up, **ask first**; do not pick
  availability by default. Example: a database error should make Store & Forward keep buffering and the
  MQTT inbox withhold its ack, not be swallowed.
- Any accepted loss window must be documented in the "Known data-loss gaps" table below.
- Re-delivery must stay safe (idempotent): readings are deduplicated by `reading_key (item_id, item_ts)`;
  InfluxDB rows are keyed by table + tags + timestamp (a replay overwrites); Postgres alerts by
  `uq_alert_events_rule_asset_time`.

## Machine security & external storage locations

This machine enforces strict security rules. Distinguish clearly between files inside this workspace and anything outside it:

- **Inside the current project folder (`c:\Users\thinhndd2\code\kepware\kepware`):** Creating and editing project files normally is allowed. Reuse existing workspace storage directories (`./alert-rules`, `./device-templates`, `./dead-letter/`, `docs/`, `infra/`, `.agents/skills/`).
- **Outside the current project folder (high-security host rule):**
  - Always follow the user's existing storage locations on this machine for host-level services and data (Mosquitto `.conf`/`.db`, InfluxDB 3 data, PostgreSQL data, Kepware DataLogger Store & Forward folder, external logs, etc.).
  - **Never silently create, modify, or probe** any file, directory, config file, Windows Service, Windows Firewall rule, database role, SQL script run, Kepware log group or IoT Gateway agent, or host-level command outside the current project folder.
  - Whenever proposing a new host-level location, configuration, or system change outside the project folder, **ask the user first** with the exact proposed path/action and wait for explicit approval.

## Architecture

```
Kepware: channel <serial> ─ device <device_name> ─ group Monitored ─ tags
   │
   ├─ IoT Gateway MQTT (QoS 1) ─> Mosquitto :1883 ─> Spring MQTT inbox
   │                                insert landing rows (source=MQTT) -> COMMIT -> ack; live-view cache
   │
   └─ DataLogger (narrow, Store & Forward ON, role `datalogger`) ─> PostgreSQL telemetry_landing
                                                                    (source=DATALOGGER)
Spring TelemetryIngestor (every 1 s, one PostgreSQL transaction):
   claim pending rows older than the reorder window -> keep first copy per (item_id, item_ts)
   -> group by (device, timestamp) -> ingestorSnapshotCache -> InfluxDB
   -> AlertEvaluationService -> alert_events -> external_mqtt_outbox -> mark ingested -> COMMIT
ExternalMqttBridgeService: external_mqtt_outbox -> external Mosquitto :1884
```

Where readings wait during an outage:

| Down | MQTT path | DataLogger path |
|---|---|---|
| Mosquitto | Lost on this path | Keeps every reading (fills the gap) |
| Spring | Broker queue (persistent session) | `telemetry_landing` pending rows |
| PostgreSQL | Broker (inbox doesn't ack) | Store & Forward file on disk |
| InfluxDB | `telemetry_landing` pending rows | `telemetry_landing` pending rows |

## Storage path invariants

- **InfluxDB is written only by `TelemetryIngestor`**, and **only the ingestor evaluates alerts**.
  The MQTT path only lands rows and updates the live view. Until the phase 3 switch the ingestor writes
  `device_telemetry_v2` (`datalogger.influx-table`), so dashboards reading `device_telemetry` see no new data.
- **MQTT inbox:** `cleanSession=false`, fixed `mqtt.client-id` (never random or per-start), QoS 1, manual
  acks. Ack only after the landing rows are committed. Insert failure → no ack. Landing `item_ts` = the
  value's own Kepware timestamp `t`, never the payload's publish time.
- **Duplicates:** the first copy of `(item_id, item_ts)` wins (`reading_key`); later copies are marked
  `duplicate=true` and logged `DEDUP_SKIPPED`. A different value for the same key logs
  `DEDUP_VALUE_MISMATCH`.
- **Influx write before commit.** A retryable failure rolls back and retries with backoff (0.5 s
  doubling to 30 s). Non-retryable 4xx rows go to `./dead-letter/telemetry.lp`; if that file can't be
  written, roll back instead.
- **Alerts and the external outbox are written in the same transaction.** If the commit fails,
  rehydrate alert state from PostgreSQL. Alert errors roll back the batch; never catch and continue.
- **Late data raises alerts, marked `late=true`** (older than `alerts.late-threshold-seconds`, default 60).
  Open/close use reading timestamps.
- **No database trigger or constraint on `telemetry_landing` that a DataLogger insert can hit.**
- **A device belongs to exactly one DataLogger log group.** Edit a group's items only when its Store &
  Forward is empty.
- **Never delete a landing row with `ingested_at IS NULL`.** Phase 1 deletes nothing.
- **Keep the InfluxDB tag set:** `channel`, `device`, `publish_mode`, plus registry tags
  (`serial_number`, `device_type`, `device_name`).
- One InfluxDB row = one device snapshot at one timestamp (one field per metric). Bad-quality readings
  remove the cached value; the row omits that field and lists it in `bad_quality_tags`. Never carry a
  last-known value forward as if it were fresh.
- While a device has bad-quality tags, non-matching alert rules hold their state (no auto-resolve).
- The live-view cache and `ingestorSnapshotCache` are separate instances.
- Log markers are a fixed vocabulary (design §4.7). Add a new one only together with that list.

## Current state of the code

| Area | State |
|---|---|
| edge-relay | **Removed** (gap detection kept, backfill removed) |
| `telemetry_landing` (`infra/postgres/001-telemetry-landing.sql`), `TelemetryIngestor` → `device_telemetry_v2`, `PipelineHealthMonitor`, late alerts, `demo.crash-point`, `infra/demo/demo-watch.ps1` | **Built** |
| `infra/postgres/002-landing-source-and-dedup.sql` (`source`, `duplicate`, `reading_key`) | **Written** (owner applies it) |
| MQTT inbox: `TelemetryProcessingService` → `MqttLandingInbox` → landing rows (`source=MQTT`, `item_ts`=`t`, `item_id`=payload `id`) → commit → ack; retries while PostgreSQL is down; live view only. No InfluxDB write, no alert evaluation | **Built** |
| Cross-source dedup via `reading_key` (first copy wins, `duplicate` flag, `DEDUP_VALUE_MISMATCH`), 2 s reorder window (`datalogger.reorder-window-ms`), `GAP_FILLED`; `infra/postgres/003` (`dl_numeric_id`); `infra/demo/setup-demo-assets.ps1` | **Built** |
| Snapshot outbox to the external broker, path names `MQTT`/`DATALOGGER`, watcher per-path column | **To build (v7 phase 1)** |

## Known data-loss gaps (open)

Update this table when a gap is fixed or added.

| Gap | Where | Planned fix |
|---|---|---|
| Both buffers overflow: broker `max_queued_messages` and Store & Forward max size exceeded | Mosquitto + DataLogger | Size both (spike S6); disk/queue alarms |
| Kepware restart or crash: no readings taken on either path | Kepware | Recorded as `GAP_UNRECOVERABLE`; a PLC counter measures it exactly |
| Gap-filled or stale readings older than the cache are stored but skip alerts | Ingestor stale-replay rule | Open question (design §9 Q1); logged `INGEST_STALE_NO_ALERT` |
| Duplicate detection needs identical timestamps on both paths; if they differ, readings are stored twice (not lost) | Ingestor dedup | S1b passed with the demo settings (device Scan Mode, IoT items on change, DataLogger UTC); `setup-demo-assets.ps1` applies them |
| DataLogger items for a device that isn't onboarded are not stored in InfluxDB | Ingestor → `./dead-letter/unknown-items.jsonl` | Kept in the dead-letter file for review |

## Deployment assumption

Single backend instance. In-memory state (snapshot caches, alert state, rule cache) and the fixed MQTT
client id are not safe for multiple replicas. Do not scale out without redesigning them.

## Stack, Naming & Safety Invariants

- **Stack**: Spring Boot `4.1.2`, Java `21`, PostgreSQL (JPA `ddl-auto: update`), InfluxDB 3 Core, Kepware IoT Gateway + DataLogger (Store & Forward), Eclipse Paho MQTT, Eclipse Milo OPC-UA, Caffeine cache.
- **Schema**: JPA entities use `ddl-auto: update`. `telemetry_landing` and `reading_key` are **not** JPA-managed: they come from idempotent SQL scripts under `infra/postgres/`, applied by hand with the owner's approval.
- **API ↔ Kepware terms**: `asset` = Kepware device, `signal group` = tag group, `signal` = tag.
- **1:1 onboarding naming**: `channel` = sanitized `serial_number` (unique 1:1), `device` = sanitized `device_name`, `tag group` = `Monitored`, `tag` = `snake_case` metric name. Allowed identifier chars: `[A-Za-z0-9_-]` (no `.`, no spaces, never leading `_` or `-`).
- **Path conventions**: full tag path `Channel.Device[.Group...].Tag`; landing `item_id` = the full tag path (`<serial>.<device_name>.Monitored.<tag>`) on both paths; IoT item name replaces `.` with `_` (strip leading `_`); OPC-UA nodeId `ns=2;s=...` (enable/disable uses `._System._Enabled`); `channel = parts[0]`, `device = parts[1]`, `tagName = parts[last]` (group omitted in InfluxDB fields and alert rules).
- **Caching invariant**: Caffeine caches Kepware Config API metadata only (`channels`, `devices`, `tagGroups`, `signals`, `iotAgents`, `iotItems`); **never** cache live telemetry, InfluxDB queries, or OPC-UA reads/writes/status.
- **Expression & SQL safety**:
  - Alert and CSV filter expressions must compile through `SafeExpressionEngine` (closed allowlist AST; never re-introduce unrestricted MVEL/reflection).
  - Hand-written SQL (`POST /api/sql/query`) allows one `SELECT`/`WITH` only; Postgres runs in a `READ ONLY` transaction with a 10 s timeout.
  - Alert rule CSVs are owned by the API (`alerts.rules.auto-reload-enabled: false`); hand edits require `POST /api/alert-rules/reload`, and `PUT /api/alert-rules/{id}` supports `expectedUpdatedAt` optimistic locking (`409 ALERT_RULE_CONFLICT`).
- **External MQTT bridge** (`ExternalMqttBridgeService`, `mqtt.external.*`, PostgreSQL outbox): sends snapshots and alerts to the external Mosquitto and receives idempotent commands.

## Conventions

- Run tests offline against H2 (PostgreSQL mode): `.\mvnw.cmd test` on Windows or `sh ./mvnw test` on Unix (`mvnw` is not executable in this checkout).
- **On-demand skills** (read only when the task touches those subsystems):
  - [kepware-datalogger-storage](.agents/skills/kepware-datalogger-storage/SKILL.md) — the storage path: MQTT inbox, DataLogger + Store & Forward, `telemetry_landing`, dedup, `TelemetryIngestor`, external outbox, log markers, the data-loss demo.
  - [kepware-naming-and-provisioning](.agents/skills/kepware-naming-and-provisioning/SKILL.md) — Kepware naming/sanitization, CSV/JSON onboarding, templates, IoT Gateway provisioning, `KepwareClient`, OPC-UA.
  - [kepware-alerts-and-querying](.agents/skills/kepware-alerts-and-querying/SKILL.md) — `STRUCTURED`/MVEL rules, `SafeExpressionEngine`, CSV rule store/locking, alert evaluation, InfluxDB 3 & CSV export, `POST /api/sql/query`.
- A deliberate shortcut gets a comment `shortcut: <the limit>, <when to upgrade>`.
- `ddl-auto: update` manages the schema; a new unique constraint is silently skipped if existing rows
  violate it, so check for duplicates before deploying constraint changes.
