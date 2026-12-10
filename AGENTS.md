# AGENTS.md

Notes for AI agents and new contributors. Read before changing anything on the telemetry or alert path.

## Product promise: no data loss

The app promises **data loss prevention** for telemetry and alerts. Treat it as a hard requirement:

- Never add a path that silently drops, overwrites or skips data (drop-oldest queues, catch-and-log
  without retry, "best effort" writes) without the owner's explicit approval.
- When a trade-off between availability and data safety comes up, **ask first**; do not pick
  availability by default.
- Any accepted loss window must be documented in the "Known data-loss gaps" table below.
- Re-delivery must stay safe (idempotent): InfluxDB rows are keyed by table + tags + timestamp
  (a replay overwrites), Postgres alerts by `uq_alert_events_rule_asset_time`.

## Machine security & external storage locations

This machine enforces strict security rules. Distinguish clearly between files inside this workspace and anything outside it:

- **Inside the current project folder (`c:\Users\thinhndd2\code\kepware\kepware`):** Creating and editing project files normally is allowed. Reuse existing workspace storage directories (`./alert-rules`, `./device-templates`, `./dead-letter/`, `docs/`, `infra/windows-server/`, `.agents/skills/`).
- **Outside the current project folder (high-security host rule):**
  - Always follow the user's existing storage locations on this machine for host-level services and data (Mosquitto `.conf`/`.db`, InfluxDB 3 data, PostgreSQL data, ThingWorx storage, Kepware Store & Forward disk buffer, external logs, etc.).
  - **Never silently create, modify, or probe** any file, directory, config file, Windows Service, Windows Firewall rule, or host-level command outside the current project folder.
  - Whenever proposing a new host-level location, configuration, or system change outside the project folder, **ask the user first** with the exact proposed path/action and wait for explicit approval.

## How telemetry is protected

The MQTT broker is the durable buffer; the app acknowledges a message only after its data is stored.

1. **Persistent session**: `cleanSession=false` with the fixed `mqtt.client-id`. The broker keeps QoS 1/2
   messages while the app is down. Never make the client id random or per-start.
2. **Manual acks**: `setManualAcks(true)`. A telemetry message's ack travels with its rows through
   `TelemetryProcessingService.processMessage(..., ack)` -> `InfluxDbTelemetryService.writeSnapshots`
   -> `BatchWriter` and runs only after `writePoints` succeeds. Every message (even one with no rows)
   goes through the writer so acks stay in arrival order. Custom listeners ack after they return.
3. **Retry**: a failed batch is retried in order with backoff (0.5 s doubling to 30 s) until it
   succeeds. Network errors, 5xx, 401/403/404/408/429 are retried.
4. **Back-pressure, never drop**: a full queue makes the MQTT thread wait. The broker then stops
   sending once its in-flight limit is reached and holds the rest.
5. **Unfixable rows** (other 4xx, e.g. type conflict) go to the dead-letter file
   (`influxdb.dead-letter-file`, default `./dead-letter/telemetry.lp`) and are then acked.
   Replay after fixing: `influxdb3 write --database kepware_telemetry --file <file>`.
   If the dead-letter file cannot be written, the batch is retried instead (never acked).
6. **Shutdown**: queued rows get one last attempt; anything not stored stays un-acked and is
   redelivered on the next start (duplicates are idempotent).

Full setup (Kepware, Mosquitto config, failure matrix, plan, acceptance test):
[docs/data-durability.md](docs/data-durability.md). Keep it in sync with code changes on this path.

Broker requirements (outside this repo): persistence enabled, a per-client queue large enough for the
longest expected InfluxDB outage (Mosquitto `max_queued_messages`, default 1000; `persistence true`),
and `influxdb.batch.max-messages` <= the broker in-flight limit (Mosquitto `max_inflight_messages`,
default 20), otherwise throughput is capped at in-flight / flush-interval.

## Known data-loss gaps (open)

Update this table when a gap is fixed or added.

| Gap | Where | Planned fix |
|---|---|---|
| Alert persistence failure (Postgres down) is logged and dropped; alert state already latched, so it never re-fires | `AlertStorageDispatcher.recordTriggeredAlert` / `recordResolvedAlert` | Retry/outbox for alert writes |
| Broker overflow: beyond `max_queued_messages` the broker itself drops | Broker config | Size the broker queue; monitor it |
| Kepware -> broker leg (Kepware's own buffering while the broker is down) | Kepware IoT Gateway | Not verified; acceptance test #3 |
| Mosquitto crash loses messages since last autosave; Mosquitto is a single point of failure | Broker | `autosave_interval 10`; clustered broker if unacceptable |
| Malformed payload / processing exception: logged and acked, raw payload not kept | `TelemetryProcessingService` | Raw dead-letter file |

## Telemetry write path

MQTT (Paho callback thread) -> `TelemetryProcessingService.processMessage` -> `DeviceSnapshotCache`
(merges partial ON_CHANGE updates) -> `InfluxDbTelemetryService.writeSnapshots` -> `BatchWriter`
queue -> `influx-batch-writer` (or `influx-writer` when batching is off) thread -> `client.writePoints`
-> MQTT ack.

- One InfluxDB row = one device snapshot at one timestamp (wide table `device_telemetry`;
  tags `channel`, `device`, `publish_mode`, plus registry metadata; one field per metric).
- Bad-quality readings (`"q": false`) remove the cached value; the row omits that field and lists
  it in `bad_quality_tags`. Never carry a last-known value forward as if it were fresh.
- While a device has bad-quality tags, non-matching alert rules hold their state (no auto-resolve).
- `/status` counters: `cycleWrites`, `onChangeWrites` (rows stored), `failedWrites` (rows in failed
  attempts, retries included), `deadLetteredWrites` (rows saved to the dead-letter file),
  `queuedMessages` (MQTT messages waiting; steadily growing = InfluxDB can't keep up).

## Deployment assumption

Single backend instance. In-memory state (snapshot cache, alert state, rule cache, batch queue) and
the fixed MQTT client id (required for the persistent session) are not safe for multiple replicas. Do not scale out without redesigning
these (see device-partitioned routing discussion in project history).

## Stack, Naming & Safety Invariants

- **Stack**: Spring Boot `4.1.2`, Java `21`, PostgreSQL (JPA `ddl-auto: update`), InfluxDB 3 Core, Eclipse Paho MQTT, Eclipse Milo OPC-UA, Caffeine cache.
- **API ↔ Kepware terms**: `asset` = Kepware device, `signal group` = tag group, `signal` = tag.
- **1:1 onboarding naming**: `channel` = sanitized `serial_number` (unique 1:1), `device` = sanitized `device_name`, `tag group` = `Monitored`, `tag` = `snake_case` metric name. Allowed identifier chars: `[A-Za-z0-9_-]` (no `.`, no spaces, never leading `_` or `-`).
- **Path conventions**: full tag path `Channel.Device[.Group...].Tag`; IoT item name replaces `.` with `_` (strip leading `_`); OPC-UA nodeId `ns=2;s=...` (enable/disable uses `._System._Enabled`); MQTT parser (`KepwarePayloadParser`) extracts `channel = parts[0]`, `device = parts[1]`, and bare `tagName = parts[last]` (group omitted in InfluxDB fields and alert rules).
- **Caching invariant**: Caffeine caches Kepware Config API metadata only (`channels`, `devices`, `tagGroups`, `signals`, `iotAgents`, `iotItems`); **never** cache live telemetry, InfluxDB queries, or OPC-UA reads/writes/status.
- **Expression & SQL safety**:
  - Alert and CSV filter expressions must compile through `SafeExpressionEngine` (closed allowlist AST; never re-introduce unrestricted MVEL/reflection).
  - Hand-written SQL (`POST /api/sql/query`) allows one `SELECT`/`WITH` only; Postgres runs in a `READ ONLY` transaction with a 10 s timeout.
  - Alert rule CSVs are owned by the API (`alerts.rules.auto-reload-enabled: false`); hand edits require `POST /api/alert-rules/reload`, and `PUT /api/alert-rules/{id}` supports `expectedUpdatedAt` optimistic locking (`409 ALERT_RULE_CONFLICT`).

## Conventions

- Run tests offline against H2 (PostgreSQL mode): `.\mvnw.cmd test` on Windows or `sh ./mvnw test` on Unix (`mvnw` is not executable in this checkout).
- **On-demand skills** (read only when the task touches those subsystems):
  - [kepware-naming-and-provisioning](.agents/skills/kepware-naming-and-provisioning/SKILL.md) — Kepware naming/sanitization, CSV/JSON onboarding, templates, IoT Gateway provisioning, `KepwareClient`, OPC-UA.
  - [kepware-alerts-and-querying](.agents/skills/kepware-alerts-and-querying/SKILL.md) — `STRUCTURED`/MVEL rules, `SafeExpressionEngine`, CSV rule store/locking, alert evaluation, InfluxDB 3 & CSV export, `POST /api/sql/query`.
  - [kepware-telemetry-durability](.agents/skills/kepware-telemetry-durability/SKILL.md) — No-data-loss hardening (alert outbox, InfluxDB alert batching, event-time snapshot cache, raw MQTT dead-letter), gap detection, and Pro/Con fault-injection testing.
  - [kepware-thingworx-and-mqtt-bridge](.agents/skills/kepware-thingworx-and-mqtt-bridge/SKILL.md) — Kepware ThingWorx Native Interface (Disk S&F), ThingWorx DB outbox + overlap replay, Local Mosquitto persistence, and External Mosquitto TLS Pub/Sub bridge.
- A deliberate shortcut gets a comment `shortcut: <the limit>, <when to upgrade>`.
- `ddl-auto: update` manages the schema; a new unique constraint is silently skipped if existing rows
  violate it, so check for duplicates before deploying constraint changes.
