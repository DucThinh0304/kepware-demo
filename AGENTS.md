# AGENTS.md

Notes for AI agents and new contributors. Read before changing anything on the telemetry or alert path.

## Direction (read first)

Telemetry is stored through **Kepware DataLogger with Store & Forward into PostgreSQL**, then ingested
by Spring into InfluxDB. MQTT (IoT Gateway → Mosquitto) is used **only for the live view**.

- Design: [docs/datalogger-architecture-v6.md](docs/datalogger-architecture-v6.md).
  Why: [docs/adr/0001-datalogger-storage-path.md](docs/adr/0001-datalogger-storage-path.md).
- Demo (the current priority): [docs/demo-data-loss.md](docs/demo-data-loss.md). Phase 1 is
  **demo first**: prove no data loss on 3–5 assets. Scale work (batch limits, throughput, housekeeping,
  partitions) is deliberately postponed; don't add it unless asked.
- Do **not** propose or build another collector, relay, bridge or broker-based buffer for storage.
  New storage-path logic goes into classes in this Spring Boot app; no new deployable services.

## Product promise: no data loss

The app promises **data loss prevention** for telemetry and alerts. Treat it as a hard requirement:

- Never add a path that silently drops, overwrites or skips data (drop-oldest queues, catch-and-log
  without retry, "best effort" writes) without the owner's explicit approval.
- When a trade-off between availability and data safety comes up, **ask first**; do not pick
  availability by default. Example: a database error should make Store & Forward keep buffering, not be
  swallowed.
- Any accepted loss window must be documented in the "Known data-loss gaps" table below.
- Re-delivery must stay safe (idempotent): InfluxDB rows are keyed by table + tags + timestamp
  (a replay overwrites), Postgres alerts by `uq_alert_events_rule_asset_time`. Landing rows may be
  duplicated by Store & Forward replays; that is harmless downstream.

## Machine security & external storage locations

This machine enforces strict security rules. Distinguish clearly between files inside this workspace and anything outside it:

- **Inside the current project folder (`c:\Users\thinhndd2\code\kepware\kepware`):** Creating and editing project files normally is allowed. Reuse existing workspace storage directories (`./alert-rules`, `./device-templates`, `./dead-letter/`, `docs/`, `infra/windows-server/`, `.agents/skills/`).
- **Outside the current project folder (high-security host rule):**
  - Always follow the user's existing storage locations on this machine for host-level services and data (Mosquitto `.conf`/`.db`, InfluxDB 3 data, PostgreSQL data, Kepware DataLogger Store & Forward folder, external logs, etc.).
  - **Never silently create, modify, or probe** any file, directory, config file, Windows Service, Windows Firewall rule, database role, Kepware log group, or host-level command outside the current project folder.
  - Whenever proposing a new host-level location, configuration, or system change outside the project folder, **ask the user first** with the exact proposed path/action and wait for explicit approval.

## Architecture

```
PLC ─> Kepware: channel <serial> ─ device <device_name> ─ group Monitored ─ tags
         │
         ├─ DataLogger log groups (narrow format, Store & Forward ON, login role `datalogger`)
         │     ON_CHANGE devices: log on data change · CYCLE devices: log at interval
         │        └─> PostgreSQL telemetry_landing (append-only, no trigger, no unique key)
         │
         └─ IoT Gateway MQTT ─> Mosquitto ─> Spring live view (best effort, never stored)

Spring TelemetryIngestor (every 1 s, one PostgreSQL transaction):
   claim pending rows (FOR UPDATE SKIP LOCKED) -> group by (device, timestamp)
   -> DeviceSnapshotCache -> InfluxDB device_telemetry -> AlertEvaluationService -> alert_events
   -> mark rows ingested -> COMMIT
```

Where readings wait during an outage:

| Down | Readings wait in |
|---|---|
| PostgreSQL | Kepware's Store & Forward file on disk |
| Spring or InfluxDB | `telemetry_landing` rows with `ingested_at IS NULL` |
| Mosquitto | Nowhere; storage doesn't use it (only the live view freezes) |

## Storage path invariants

- **InfluxDB is written only by `TelemetryIngestor`.** The live view never writes InfluxDB or raises alerts.
- **Influx write before commit.** Rows are marked ingested only in the same transaction that follows a
  successful InfluxDB write. A retryable failure rolls back and retries with backoff (0.5 s doubling to
  30 s). Unfixable rows (non-retryable 4xx) go to the dead-letter file (`influxdb.dead-letter-file`,
  default `./dead-letter/telemetry.lp`); if that file can't be written, roll back instead.
- **Alerts are evaluated in the same transaction.** If the commit fails, rehydrate alert state from
  PostgreSQL (in-memory state isn't rolled back). Alert evaluation errors roll back the batch; never
  catch and continue.
- **Late data raises alerts, marked `late=true`** (reading older than `alerts.late-threshold-seconds`,
  default 60, when evaluated). Alert open/close use reading timestamps.
- **No database trigger on the landing table, and nothing that makes inserts fail for bad data.**
  The only acceptable insert failure is the database being down, which Store & Forward buffers.
- **A device belongs to exactly one DataLogger log group** (keeps per-device time order on drain).
- **Never delete a landing row with `ingested_at IS NULL`.** Phase 1 deletes nothing.
- **Keep the InfluxDB tag set:** `channel`, `device`, `publish_mode`, plus registry tags
  (`serial_number`, `device_type`, `device_name`). A new tag set creates new series and breaks queries,
  CSV export and gap detection.
- One InfluxDB row = one device snapshot at one timestamp (wide table `device_telemetry`; one field per
  metric). Bad-quality readings remove the cached value; the row omits that field and lists it in
  `bad_quality_tags`. Never carry a last-known value forward as if it were fresh.
- While a device has bad-quality tags, non-matching alert rules hold their state (no auto-resolve).
- Live-view cache and the ingestor's `DeviceSnapshotCache` are **separate instances**.
- Edit a DataLogger group's item list only when its Store & Forward is empty (landing lag ≈ 0).
- Log markers are a fixed vocabulary (see design §3.8). Add a new one only together with an update to the
  design doc.

## Current state of the code (transition)

The code still contains parts that are being removed. Don't extend them; keep them working until removed.

| In code today | Status |
|---|---|
| `edge-relay/` module, `UpstreamRelayClient`, `UpstreamRelayProperties`, backfill in `GapDetectionBackfillService`, onboarding `EDGE_RELAY` branch | **Deleted in phase 1** (first commit). Report devices onboarded with the `EDGE_RELAY` agent before deleting |
| MQTT → `TelemetryProcessingService` → InfluxDB write + alert evaluation (manual acks, persistent session) | **Deleted at cutover (phase 4)**. Until then it keeps writing `device_telemetry`, and the new ingestor writes `device_telemetry_v2` |
| `TelemetryIngestor`, `telemetry_landing`, live-view cache, `late` alert flag, demo watcher | **To be built in phase 1** |

## Known data-loss gaps (open)

Update this table when a gap is fixed or added.

| Gap | Where | Planned fix |
|---|---|---|
| Store & Forward overflow: beyond its max size, DataLogger loses readings | Kepware DataLogger | Size it from spike S6; disk alarm |
| Kepware restart or crash: no readings taken while it's down | Kepware | Recorded as `GAP_UNRECOVERABLE`; a PLC counter measures it exactly |
| Truly stale rows (older than the cache, e.g. right after hydration) are stored but skip alerts | `DeviceSnapshotCache` stale replay | Open question (design §9 Q1b); log `INGEST_STALE_NO_ALERT` |
| DataLogger items for a device that isn't onboarded are ingested but not stored in InfluxDB | `TelemetryIngestor` (`UNKNOWN_ITEM`) | Open question (design §9 Q7) |
| Until cutover, the legacy MQTT path has no recovery for broker-down gaps (edge-relay backfill removed) | Legacy path only | Accepted; the new path is the one being proven |

## Deployment assumption

Single backend instance. In-memory state (snapshot cache, alert state, rule cache) is not safe for
multiple replicas. Do not scale out without redesigning it.

## Stack, Naming & Safety Invariants

- **Stack**: Spring Boot `4.1.2`, Java `21`, PostgreSQL (JPA `ddl-auto: update`), InfluxDB 3 Core, Kepware DataLogger (Store & Forward), Eclipse Paho MQTT (live view), Eclipse Milo OPC-UA, Caffeine cache.
- **Schema**: JPA entities use `ddl-auto: update`. The DataLogger landing table is **not** a JPA-managed schema: it's created by an idempotent SQL script under `infra/`, applied by hand with the owner's approval.
- **API ↔ Kepware terms**: `asset` = Kepware device, `signal group` = tag group, `signal` = tag.
- **1:1 onboarding naming**: `channel` = sanitized `serial_number` (unique 1:1), `device` = sanitized `device_name`, `tag group` = `Monitored`, `tag` = `snake_case` metric name. Allowed identifier chars: `[A-Za-z0-9_-]` (no `.`, no spaces, never leading `_` or `-`).
- **Path conventions**: full tag path `Channel.Device[.Group...].Tag`; DataLogger item id = the full tag path (`<serial>.<device_name>.Monitored.<tag>`); IoT item name replaces `.` with `_` (strip leading `_`); OPC-UA nodeId `ns=2;s=...` (enable/disable uses `._System._Enabled`); `channel = parts[0]`, `device = parts[1]`, `tagName = parts[last]` (group omitted in InfluxDB fields and alert rules).
- **Caching invariant**: Caffeine caches Kepware Config API metadata only (`channels`, `devices`, `tagGroups`, `signals`, `iotAgents`, `iotItems`); **never** cache live telemetry, InfluxDB queries, or OPC-UA reads/writes/status.
- **Expression & SQL safety**:
  - Alert and CSV filter expressions must compile through `SafeExpressionEngine` (closed allowlist AST; never re-introduce unrestricted MVEL/reflection).
  - Hand-written SQL (`POST /api/sql/query`) allows one `SELECT`/`WITH` only; Postgres runs in a `READ ONLY` transaction with a 10 s timeout.
  - Alert rule CSVs are owned by the API (`alerts.rules.auto-reload-enabled: false`); hand edits require `POST /api/alert-rules/reload`, and `PUT /api/alert-rules/{id}` supports `expectedUpdatedAt` optimistic locking (`409 ALERT_RULE_CONFLICT`).
- **External MQTT bridge** (`ExternalMqttBridgeService`, `mqtt.external.*`): a separate feature that sends alert events to an external broker and receives idempotent commands. It is not part of the storage path; keep it.

## Conventions

- Run tests offline against H2 (PostgreSQL mode): `.\mvnw.cmd test` on Windows or `sh ./mvnw test` on Unix (`mvnw` is not executable in this checkout).
- **On-demand skills** (read only when the task touches those subsystems):
  - [kepware-datalogger-storage](.agents/skills/kepware-datalogger-storage/SKILL.md) — the storage path: DataLogger + Store & Forward, `telemetry_landing`, `TelemetryIngestor`, live view, log markers, the data-loss demo, and what is being removed.
  - [kepware-naming-and-provisioning](.agents/skills/kepware-naming-and-provisioning/SKILL.md) — Kepware naming/sanitization, CSV/JSON onboarding, templates, IoT Gateway provisioning, `KepwareClient`, OPC-UA.
  - [kepware-alerts-and-querying](.agents/skills/kepware-alerts-and-querying/SKILL.md) — `STRUCTURED`/MVEL rules, `SafeExpressionEngine`, CSV rule store/locking, alert evaluation, InfluxDB 3 & CSV export, `POST /api/sql/query`.
- A deliberate shortcut gets a comment `shortcut: <the limit>, <when to upgrade>`.
- `ddl-auto: update` manages the schema; a new unique constraint is silently skipped if existing rows
  violate it, so check for duplicates before deploying constraint changes.
