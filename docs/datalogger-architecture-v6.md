# Kepware Data-Loss Prevention: DataLogger Architecture and Removal of edge-relay (v6)

> Status: v6 draft (15 Dec 2026), for review. **Replaces v1–v5.** No code has been changed yet.
> Fixed decisions (not up for debate in this doc): **edge-relay is removed** and **Kepware DataLogger
> with Store & Forward becomes the storage path.**
> Out of scope: installing or running Windows services, process management, Docker (none is used).
> Everything stays on one Windows machine.
> Project conventions (see `AGENTS.md`): channel = sanitized `serial_number`, device = sanitized
> `device_name`, tag group = `Monitored`, tag = `snake_case` metric. One channel holds exactly one device.

---

## 0. TL;DR

- **Main change from v5:** DataLogger writes in **narrow** format into **one append-only landing
  table** with **no trigger**. All logic stays in Java and reuses code that already exists and is
  tested: `DeviceSnapshotCache`, the Influx writer, the alert engine, and the alert outbox.
- **Why:** the v5 trigger could drop data silently in three places, needed a schema change for every
  onboarding, and could hit PostgreSQL's row-size limit. It also couldn't be tested on H2.
- **Kept from v5:** the spike → shadow → cutover → delete phases, claim-based ingest, the retention
  guard, the `seq` demo counter, and the demo scenarios.
- **Fixed from v5:** the edge-relay removal list (it is wired into the main app), Kepware item ids
  (`Monitored` group), the Influx tag set (unchanged), the rule source (API-owned CSV, unchanged), and
  the MQTT live-view session settings.
- **Net maintenance:** minus one service (edge-relay) and one database (`relay_db`); plus one Kepware
  plug-in and one PostgreSQL table.
- **Demo first:** phase 1 builds only what's needed to show, on 3–5 assets, that nothing is lost when
  any part is down ([demo-data-loss.md](demo-data-loss.md)). Batch sizing, throughput, housekeeping and
  other scale work come later (§11).

---

## 1. Current architecture (verified in code, 15 Dec 2026)

```
PLC ─> Kepware (channel per asset) ─> IoT Gateway MQTT (QoS 1) ─> Mosquitto (durable buffer)
                                                                    │ cleanSession=false, manual ack
                                                                    v
   Spring: MqttSubscriberService -> KepwarePayloadParser -> TelemetryProcessingService
           -> DeviceSnapshotCache (event-time merge) -> InfluxDbTelemetryService/BatchWriter
           -> ack after store; AlertEvaluationService -> AlertStorageDispatcher
              (PostgreSQL + alert_outbox + AlertDiskSpool, optional Influx alert table)
           GapDetectionBackfillService: finds CYCLE gaps in Influx, backfills from edge-relay over REST
           ExternalMqttBridgeService: outbound alerts / inbound commands to an external broker

edge-relay (separate Spring Boot app, :8081, own DB relay_db):
   RelayCollectorService polls Kepware over OPC-UA -> relay_telemetry_outbox (7–30 day retention)
   RelayMqttPublisherService -> same Mosquitto; can replace IoT Gateway MQTT (onboarding "EDGE_RELAY")
```

### 1.1 What v5 got wrong about the current state

| v5 said | Actually |
|---|---|
| edge-relay "doesn't cover the main failure" | It **does** cover broker-down: it buffers in `relay_db` and the main app backfills from it. Its real weaknesses are listed in §1.2. |
| Removal = the `edge-relay/` folder | edge-relay is also wired into the main app (see §6.1) |
| Alert writes are lost when PostgreSQL is down | Already fixed: `AlertDiskSpool` + `alert_outbox`. The gap table in `AGENTS.md` is out of date. |
| Rules come from a folder with hot reload | The API owns the rule CSVs (`auto-reload-enabled: false`, optimistic locking, `POST /api/alert-rules/reload`) |
| Influx tag `device_id` | Tags are `channel`, `device`, `publish_mode`, `serial_number`, `device_type`, `device_name` |
| "SQL migrations" + green tests | No Flyway (`ddl-auto: update`); tests run on H2, which has no plpgsql, partitions or `jsonb` |
| Item id `PUMP01.PUMP01.seq` | `<serial>.<device_name>.Monitored.<tag>` |

### 1.2 Why edge-relay is removed (the reasons the decision record should state)

| Problem | Effect |
|---|---|
| It polls OPC-UA at an interval | Changes between polls are missed; it is a sampled copy, not a log of every change |
| It is a second deployable service with its own database | Extra things to run, configure, back up and upgrade |
| Backfill covers only `CYCLE` devices | `ON_CHANGE` devices have no recovery path |
| It rebuilds in custom code what DataLogger + Store & Forward does inside Kepware | Duplicate effort; the Kepware feature has a disk buffer and is supported by the vendor |
| The IoT Gateway → broker leg still has no disk buffer | Broker down = data recovered only through the polled, CYCLE-only backfill |

---

## 2. Target architecture

```
PLC ─> Kepware
        Channel <serial> ─ Device <device_name> ─ Monitored ─ tags (+ seq in the demo)
        │
        ├─ DataLogger log groups (NARROW format, Store & Forward ON, login role `datalogger`)
        │     ON_CHANGE devices -> group(s) "log on data change"
        │     CYCLE devices     -> group(s) "log at interval"
        │          └─> PostgreSQL telemetry_landing   (append-only; no trigger; no unique key)
        │
        └─ IoT Gateway MQTT ─> Mosquitto ─> Spring live view (best effort, not stored)

Spring (existing app; no new service)
  TelemetryIngestor (every 1 s, one PostgreSQL transaction per batch):
     claim rows (FOR UPDATE SKIP LOCKED) -> group by (device, timestamp)
     -> DeviceSnapshotCache.mergeAndGetTransition (existing)
     -> Influx device_telemetry (existing writer, SAME tags)
     -> AlertEvaluationService -> alert_events (existing, same transaction)
     -> mark rows ingested -> commit
  Housekeeping (@Scheduled): delete ingested landing rows past retention; watch backlog and disk
  PipelineHealthMonitor: landing lag, ingest backlog, path states, log markers
```

### 2.1 Responsibilities

| Component | Responsibility | Durable? |
|---|---|---|
| DataLogger + Store & Forward | Every reading into PostgreSQL; buffers to disk while PostgreSQL can't be reached | Yes |
| `telemetry_landing` | **Single source of truth** for stored readings, until retention | Yes |
| `TelemetryIngestor` | The only Influx writer; alert evaluation; crash-safe through the transaction | State in PostgreSQL |
| IoT Gateway + Mosquitto + live view | Live dashboard values only | No (best effort) |
| `PipelineHealthMonitor` | Detection, path states, log markers | – |
| Housekeeping | Retention with guard, disk watch | – |

### 2.2 Why narrow format and no trigger (the main change from v5)

| | v5: wide cohort + trigger | **v6: narrow + append-only (chosen)** |
|---|---|---|
| What each row holds | 10 assets × N tags × (value, time, quality) | One tag change: item id, value, quality, time |
| Data kept | Other tags are kept only when the asset's `seq` changes | **Every change, with its own timestamp and quality** (same as today's ON_CHANGE) |
| Size limits | 1,600 columns; **8 KB per row** (doubles and timestamps aren't moved out of the row): 10 assets × 50 tags ≈ 9 KB **fails** | None |
| Onboarding | ALTER TABLE + `cohort_asset` + edit group | Add items to a group; **no database change** |
| Silent drop paths | 3 (see §2.3) | **0**: if an insert fails, Store & Forward keeps the data on disk |
| Needs `seq` on every device | Yes: rows without `seq__t` are skipped | No. `seq` is for the demo, or for PLCs that provide a counter |
| Testable on H2 | No (plpgsql, `jsonb`, partitions) | **Yes** (logic is in Java) |
| Duplicate handling | Fingerprint table + `dedup_audit` | Not needed: Influx overwrites the same tags + timestamp; alerts have a unique key |
| Insert rate (100 assets × 10 tags, 1 change/s each) | ~100 rows/s | **~1,000 rows/s** ← main production risk, measured later (§11) |

**Fallback (later, §11):** if narrow can't keep up at production scale, use wide groups, but without the three silent
drops in §2.3, and with group size set by tag count (row ≤ ~6 KB), not a fixed 10 assets.

### 2.3 The v5 trigger's silent drop paths (why it was removed)

| v5 code | Problem |
|---|---|
| `EXCEPTION WHEN OTHERS -> landing_error; RETURN NULL` | Catch-and-log without retry, which `AGENTS.md` forbids. Nothing replays `landing_error`. Letting Store & Forward stall would have kept the data. |
| `CONTINUE WHEN v_ts IS NULL` | Every device with no `seq` tag is skipped. Real PLC devices have no `seq`. |
| `ON CONFLICT (device_id, ts_utc) DO NOTHING` on wide rows | A newer value of another tag, arriving between two `seq` ticks, is discarded |
| `md5(to_jsonb(NEW))` fingerprint | Never matches if the landing table has any default column (id, insert time). It is also redundant with `ON CONFLICT`. |
| `BEFORE` trigger returning NULL | No raw copy is kept; a wrong `cohort_asset` row discards that asset's data |

---

## 3. Key design pieces

### 3.1 Landing table

Created by an idempotent SQL script under `infra/` (applied once by hand), **not** by `ddl-auto`, and
not by DataLogger. Column types are confirmed in spike S1.

```sql
CREATE TABLE telemetry_landing (
  id           bigserial PRIMARY KEY,
  item_id      text        NOT NULL,          -- <serial>.<device_name>.Monitored.<tag>
  num_value    double precision,
  str_value    text,
  quality      integer,                       -- DataLogger quality; type confirmed in S1
  item_ts      timestamp(3) NOT NULL,         -- as written by DataLogger; UTC vs local confirmed in S1
  inserted_at  timestamptz NOT NULL DEFAULT now(),
  ingested_at  timestamptz                    -- NULL = waiting for ingest
);
CREATE INDEX telemetry_landing_pending ON telemetry_landing (id) WHERE ingested_at IS NULL;
CREATE INDEX telemetry_landing_retention ON telemetry_landing (ingested_at) WHERE ingested_at IS NOT NULL;
GRANT INSERT ON telemetry_landing TO datalogger;
GRANT USAGE ON SEQUENCE telemetry_landing_id_seq TO datalogger;
```

- **No unique key, no trigger.** An insert can only fail if PostgreSQL itself is down or full. Then
  Store & Forward buffers, which is the correct no-loss behaviour.
- Duplicate rows (Store & Forward replays) are harmless downstream; the ingestor counts them for
  `DEDUP_*` logs.
- **No partitions for now.** Retention is a batched `DELETE` of rows that were ingested long enough
  ago. `shortcut: plain table + batched delete, switch to daily partitions if the landing table
  passes ~50 M rows or delete runs take longer than a minute.`

### 3.2 Log groups

| Setting | Value |
|---|---|
| Format | **Narrow** |
| Trigger | ON_CHANGE devices: log on data change. CYCLE devices: log at the device's publish interval |
| Target | Existing `telemetry_landing` (DataLogger must not create tables) |
| Store & Forward | On, with a max size set from spike S6 |
| Login | Role `datalogger`, INSERT only |
| Group size | Start with one group per publish mode; split by onboarding wave if spike S7 shows a group can't keep up |
| **Invariant** | **A device belongs to exactly one group.** Store & Forward drains in order per group, so this keeps each device's rows in time order. |

The CYCLE / ON_CHANGE split keeps today's `publish_mode` tag values and keeps CYCLE gap detection
working.

### 3.3 Ingest loop

```
every 1 s (single instance):
  BEGIN
    SELECT ... FROM telemetry_landing WHERE ingested_at IS NULL
      ORDER BY id FOR UPDATE SKIP LOCKED          -- all pending rows; no batch limit (§11)
    parse item_id -> (channel, device, tag); unknown device -> UNKNOWN_ITEM log, still ingested
    sort by (device, item_ts); group rows with the same (device, item_ts) into one reading batch
    DeviceSnapshotCache.mergeAndGetTransition -> SnapshotRow list
    write Influx synchronously (bounded attempts):
        ok               -> continue
        retryable error  -> ROLLBACK, back off (0.5 s doubling to 30 s), try again next tick
        unfixable 4xx    -> dead-letter file (existing), then continue
    AlertEvaluationService.evaluate(...)  -> alert_events rows in THIS transaction
    UPDATE telemetry_landing SET ingested_at = now() WHERE id IN (...)
  COMMIT
  if COMMIT fails -> rehydrate alert state from PostgreSQL (existing hydrateActiveStatesOnStartup)
```

| Point | Why |
|---|---|
| One transaction per batch | Influx write → alerts → mark ingested. A crash before commit means the rows are claimed again; the Influx write overwrites the same points and the alert rows were rolled back. No `ingest_batch` table needed. |
| Influx write before commit | Same rule as today's "ack only after store" |
| `SKIP LOCKED` + `ingested_at`, not "id > last id" | Ids from concurrent inserts can commit out of order |
| Rollback on Influx failure instead of retrying inside the transaction | Keeps transactions short; DataLogger inserts are never blocked |
| Rehydrate alert state after a failed commit | The alert engine keeps in-memory state that a rollback doesn't undo |
| Influx tag set unchanged | A new tag set creates new series and breaks export, queries and gap detection |

Replaces the MQTT `ack` passed to `InfluxDbTelemetryService.writeSnapshots(mode, rows, ack)`. The
batch's "ack" becomes "commit the transaction".

### 3.4 Late data and alerts

**Decided (15 Dec 2026, owner):** data drained after an outage raises alerts, marked `late=true`.

Today, a reading older than the cache (`staleReplay`) is written to Influx but **skips alert
evaluation**. When PostgreSQL comes back after an outage, Store & Forward drains minutes of old rows.
Because each device is in one group, they arrive in order, so they are **not** stale relative to the
cache and alerts are evaluated normally.

- An alert is `late=true` when its triggering reading's timestamp is more than 60 s older than the
  time it was evaluated (`alerts.late-threshold-seconds`, default 60).
- `late` is stored on `alert_events` (new nullable boolean column; existing rows stay `NULL` = not late)
  and is included in the alert API response and in the external MQTT bridge payload, so consumers
  can tell an old alert from a current one.
- Alert open and close follow the reading timestamps, not the evaluation time, so an episode that
  opened and closed during the outage is stored as a closed alert with both times, marked late.
- Log: `ALERT_OPENED ... late=true lag_s=<n>` / `ALERT_CLOSED ... late=true`.

Still open (§9 Q1b): rows that are truly stale (older than the cache, for example after the cache was
hydrated from Influx) keep today's behaviour: written, no alert. This must be logged
(`INGEST_STALE_NO_ALERT`) and accepted in the gap table, or changed.

### 3.5 `seq` (demo and PLC counters)

- Demo: a Simulator tag `seq` = `RAMP(1000, 0, 2147483647, 1)` on each demo device. Scan rate ≤ half the
  ramp period.
- Real PLCs: use a PLC counter if one exists (it survives a Kepware restart, so a jump gives the exact
  number of missed readings). If there isn't one, continuity is judged by CYCLE intervals and
  `_System._Error`.
- `seq` is an ordinary field. Nothing in the storage path depends on it.

### 3.6 Live view (MQTT)

- `MqttSubscriberService` + `KepwarePayloadParser` stay, feeding a live-only cache. They no longer
  write Influx or evaluate alerts.
- **Recommended:** clean session and auto-ack. With `cleanSession=false`, the broker queues messages
  while Spring is down and replays them on restart, so the live view would show old values as current.
  This is a small code change; see §9 Q6.
- The live cache must be a **separate instance** from the ingestor's `DeviceSnapshotCache`. Sharing one
  would mix live and stored event times.

### 3.7 Alerts

Unchanged rule handling: the API-owned CSV store, `SafeExpressionEngine`, optimistic locking and
`POST /api/alert-rules/reload`. Evaluation moves from the MQTT path into the ingest loop.

`AlertDiskSpool` and `alert_outbox` stay. They become mostly idle, because when PostgreSQL is down there
is nothing to ingest. Remove them only later, in a separate decision.

`AlertEvaluationService` errors are currently caught and logged (`TelemetryProcessingService`). In the
ingestor, an evaluation error must roll back the batch and retry; it must not drop the alert.

### 3.8 Detection and logs

| Live (MQTT) | Landing (PG) | Ingest backlog | Diagnosis |
|---|---|---|---|
| moving | moving | ~0 | Healthy |
| stuck | moving | ~0 | Live path down; **storage fine** |
| moving | stuck | ~0 | DataLogger not landing → **Store & Forward buffering** |
| moving | moving | rising | Influx down or ingest stuck |
| stuck | stuck | – | Kepware or the device down (`_System._Error` tells which) |

Log markers (adding a new one means updating `AGENTS.md`): `PIPELINE_STATUS`, `PATH_STATE_CHANGE`,
`LANDING_LAG`, `INGEST_BATCH`, `INGEST_LATE_DATA`, `INGEST_STALE_NO_ALERT`, `INGEST_RETRY`,
`DEDUP_SKIPPED`, `UNKNOWN_ITEM`, `SEQ_TRACK`, `SEQ_CONTINUITY`, `SEQ_RESET`, `GAP_UNRECOVERABLE`,
`ALERT_OPENED`, `ALERT_CLOSED`, `ASSET_ONBOARDED`, `HOUSEKEEPING_*`.

```
SEQ_TRACK 7A21X live=420 landing=119 influx=119 backlog=0
INGEST_LATE_DATA 7A21X rows=300 oldest=2026-12-15T08:01:12Z
SEQ_CONTINUITY 7A21X range=1..730 missing=0 dup=0 (landing, distinct) missing=0 dup=0 (influx)
DEDUP_SKIPPED source=DATALOGGER_SF device=7A21X rows=2
```

### 3.9 Housekeeping (later, §11)

**Phase 1 deletes nothing.** Landing rows stay until housekeeping is built, which is the safest choice
for the demo. The design for later:

| Job | Guard |
|---|---|
| Delete landing rows with `ingested_at` older than retention (demo 2 h, prod 14 days), in batches of 10 k | **Never delete rows with `ingested_at IS NULL`**; retention ≥ longest outage + drain time |
| Warn when the ingest backlog or landing lag passes a threshold | – |
| Warn on `UNKNOWN_ITEM` | A DataLogger item without an onboarded device |
| Dead-letter file rotation | Review, don't just delete |
| Disk usage: PostgreSQL, Influx, Store & Forward folder, logs | Same disk for everything |

### 3.10 Onboarding

1. Existing flow creates the channel, device and `Monitored` tags (and the registry row).
2. Add the device's items to its publish-mode log group: through the Configuration API if spike S8
   shows it works, otherwise by hand with a checklist.
3. **Only edit a group when its Store & Forward is empty** (landing lag ≈ 0). The DataLogger manual
   warns that a changed item list can make a non-empty Store & Forward file incompatible.
4. No database change is needed.
5. Log `ASSET_ONBOARDED device=<serial> group=<name> sf_was_empty=true`.

Deleting a device removes its items from the group, under the same rule.

---

## 4. Phases

| Phase | Goal | Done when | Old path |
|---|---|---|---|
| **0. Spike** (≈1 day) | Prove DataLogger keeps data through outages | S0, S1, S2, S4, S5 pass (§7) | Untouched |
| **1. Build, demo first + delete edge-relay** | **Delete all edge-relay code and docs (§6, phase 1 rows) first**, then: landing table, simple ingestor writing **`device_telemetry_v2`** (same tags), log markers, demo watcher. No housekeeping, no tuning | edge-relay gone (build + tests green, search finds only the ADR); demo scenarios S1–S4 in [demo-data-loss.md](demo-data-loss.md) show `✔ RECOVERED` | Still writes `device_telemetry`, **without** edge-relay backfill |
| **2. Shadow run** (1–3 days) | Both paths side by side; failure demos | New path: no gaps. Old path shows its gaps (evidence for the leader) | Running |
| **3. Cutover** | Ingestor writes `device_telemetry`; alerts move into the ingest loop; MQTT becomes live-only | Dashboards, export and alerts read the new data | MQTT stops writing Influx |
| **4. Delete the old MQTT storage path** | §6, phase 4 rows | Build + tests green; search finds no "broker = durable buffer" | **Gone** |
| **5. Demo** | §5 | Proof queries clean | – |

The shadow table uses its own Influx table, because MQTT and DataLogger timestamps differ; writing both
into one table would create near-duplicate points.

**Rollback:** in phases 1–3, disable the log groups and the ingestor; the old MQTT path is still
running. edge-relay is **not** coming back (owner decision, 15 Dec 2026); restoring it would be a
`git revert` of its own commit. After phase 4, rollback is `git revert`, so start phase 4 only after
the demo is approved.

**Effect of deleting edge-relay early:** until cutover, the old MQTT path has no recovery for
broker-down gaps (it had edge-relay backfill for CYCLE devices). That is accepted: the new path is
the one being proven, and the old path's gaps are part of the side-by-side evidence. Record it in the
`AGENTS.md` gap table during phase 1.

**Check before deleting:** any device onboarded with the `EDGE_RELAY` agent has IoT Gateway MQTT turned
off, so after edge-relay is gone it sends nothing to the old path. Phase 1 lists those devices from the
onboarding registry and reports them; re-provisioning them with IoT Gateway MQTT is done only with the
owner's OK.

---

## 5. Demo scenarios

**The leader demo is in [demo-data-loss.md](demo-data-loss.md)** (4 assets, 4 scenarios + optional
Kepware restart, with a demo-only watcher script). The table below is the full engineering test
list for the shadow run, not the leader demo.

| # | Action | Expected | Pass |
|---|---|---|---|
| D0 Baseline | Run 3 min | `INGEST_BATCH` each second; backlog 0 | live = landing = Influx `seq` |
| D1 Broker down | Stop Mosquitto 2 min | Live path DOWN; storage continues | `missing=0` (shadow: old table shows a gap) |
| **D2 PostgreSQL down** | Stop PostgreSQL 5 min | Landing BACKING_UP → PG up → `INGEST_LATE_DATA` → drain → backlog 0 | Clean continuity; Store & Forward file grows then shrinks |
| D3 DataLogger blocked | `ALTER ROLE datalogger NOLOGIN` + end its sessions, 3 min | `reason=DATALOGGER_NOT_LANDING` while live and Spring are fine | Correct diagnosis, clean continuity |
| D4 Spring crash mid-batch | Crash flag `AFTER_INFLUX`, restart | Batch claimed again; Influx overwrite | Influx point count unchanged |
| D5 Spring down | Stop Spring 5 min | Backlog grows, then drains | Clean continuity |
| D6 Influx down | Stop InfluxDB 3 min | `INGEST_RETRY`, backlog rising → drains | Clean continuity |
| D7 Kepware restart | Restart Kepware | `GAP_UNRECOVERABLE reason=KEPWARE_DOWN`, `SEQ_RESET` | Gap recorded, not hidden |
| D8 One device down | Disable data collection on one device | `GAP_UNRECOVERABLE <serial> reason=SOURCE_OFFLINE`; others healthy | Gap attributed to that device only |
| D9 Alert + crash | Trigger a rule, crash at `AFTER_INFLUX` | Alert rolled back with the batch, raised once on retry | One alert row |
| D10 Onboarding | Add a device to a group with empty Store & Forward | `ASSET_ONBOARDED sf_was_empty=true` | Other devices unaffected |
| D11 Housekeeping | Seed old ingested and old **un-ingested** rows | Ingested deleted; un-ingested kept | No un-ingested row deleted |
| D12 Store & Forward full (spike only) | Small max size, PostgreSQL down until full | Observe | Defines the real "no loss" limit |

For the leader demo order, see [demo-data-loss.md §6](demo-data-loss.md).

---

## 6. Removing the previous architecture

### 6.1 Removal map (verified with `rg`)

| Part | Action | Phase |
|---|---|---|
| `edge-relay/` (code, `pom.xml`, `application.yml`, tests, wrappers) | **DELETE** | **1** |
| `GapDetectionBackfillService`: backfill half | **DELETE**. Keep detection (CYCLE `LAG(time)` query) and report gaps to `GAP_UNRECOVERABLE` | **1** |
| `UpstreamRelayClient`, `UpstreamRelayProperties`, relay config in `application.yml` | **DELETE** | **1** |
| `DeviceOnboardingService`: `EDGE_RELAY` agent branch, relay sync on create/delete | **DELETE**; IoT Gateway MQTT is always provisioned | **1** |
| `Stage2RelayBackfillExternalTest` and relay assertions in other tests | **DELETE / CHANGE** | **1** |
| "Relay" wording in `KepwarePayloadParser` | **CHANGE** comments and log text only. The `properties`/`tags` payload format is shared with ThingWorx, so the parsing code stays until §9 Q5 is answered | **1** |
| All docs on the old architecture (edge-relay, ThingWorx, broker as durable buffer): `docs/data-durability.md`, `docs/durability-options/`, `docs/thingworx-architecture-showcase.md`, `docs/figma-durability-showcase.*`, `docs/sequence-diagrams.svg`, `docs/Mosquitto-Spring-Failure-Showcase.pptx`, `infra/windows-server/LOCAL-SHOWCASE-RUNBOOK.md`, `infra/windows-server/mosquitto-local.conf`, skills `kepware-telemetry-durability` and `kepware-thingworx-and-mqtt-bridge` | **DONE (15 Dec 2026)**: deleted; `AGENTS.md`, `README.md`, `ARCHITECTURE_DIAGRAMS.md` rewritten; new skill `kepware-datalogger-storage` | **1** |
| One decision record `docs/adr/0001-datalogger-storage-path.md` | **DONE (15 Dec 2026)** | **1** |
| `TelemetryProcessingService` → Influx write + alert evaluation (MQTT as storage path) | **DELETE** after cutover | 4 |
| `MqttSubscriberService`, `KepwarePayloadParser` | **KEEP**, live only. Remove the ThingWorx payload format only if no live source sends it (§9 Q5) | 4 |
| `DeviceSnapshotCache`, `DeviceSnapshotHydrator`, `InfluxDbTelemetryService`, dead-letter | **KEEP**, used by the ingestor | – |
| `BatchWriter` | **KEEP** if the ingestor uses it in synchronous mode, else **DELETE** (decide in phase 1) | 4 |
| Alert engine, rule store, `AlertStorageDispatcher`, outbox, spool | **KEEP** | – |
| `ExternalMqttBridgeService` | **KEEP**: a separate feature (external alerts/commands), not part of the storage path | – |
| "Current state of the code" table in `AGENTS.md` and §6 of the `kepware-datalogger-storage` skill | **DELETE** once the legacy code is gone | 4 |

### 6.2 Outside the project folder (ask first, per `AGENTS.md`)

These are **not** touched by the code change. Each needs the owner's explicit approval, with the exact
path or action:

- Dropping the `relay_db` database and stopping the edge-relay process.
- Creating the `datalogger` role and running the landing-table script on the production PostgreSQL.
- DataLogger log groups and the Store & Forward folder location in Kepware.
- Any Mosquitto configuration change.

---

## 7. Spike (phase 0) go/no-go

| # | Test | Pass |
|---|---|---|
| S0 | Connections per log group (`pg_stat_activity` for `datalogger`) | Recorded |
| S1 | Narrow row → `telemetry_landing` | Column types, item id format, quality values and timestamp zone (UTC vs UTC+7) and precision recorded |
| S2 | Narrow + log on data change | Only changed items are written, each with its own timestamp |
| S3 | Insert rate: 100 simulated devices × 10 tags at 1 change/s | ≥ 1,000 rows/s sustained with no growing Store & Forward backlog; else fall back to wide (§2.2) |
| S4 | PostgreSQL stopped 5 min | Store & Forward drains fully; drain time noted; continuity clean |
| S5 | Kepware restart while PostgreSQL is down | Store & Forward survives and drains |
| S6 | Store & Forward full | Behaviour documented; sets the max size |
| S7 | 4 h soak at the target load | No stall; disk growth ≈ estimate |
| S8 | DataLogger group create/edit through the Configuration API | Possible or not (decides onboarding automation) |
| S9 | Item added to a group with empty vs non-empty Store & Forward | Confirms the drain-safe onboarding rule |

**Go** if S0, S1, S2, S4 and S5 pass: these prove no data is lost. S3, S6, S7 and S8 are about scale
and onboarding automation; they move to later work (§11) and don't block the demo. If a required test
fails, stop and bring the results back.

---

## 8. Drawbacks and gotchas

| Item | Detail | Mitigation |
|---|---|---|
| Influx gets data later | DataLogger insert + 1 s poll ≈ 2–5 s | Live view uses MQTT |
| DataLogger becomes critical | If it stops, nothing new is stored | Landing-lag alarm within seconds; spike + soak |
| Narrow insert rate | One insert per tag change; DataLogger inserts one row at a time | Not a demo concern; measured later (§11); wide fallback |
| Kepware restart = gap | Nobody polls during a restart | Detected and recorded; a PLC counter measures it exactly |
| Store & Forward limit | Beyond max size, data is lost | Size from S6; disk alarm; add to the gap table |
| Group edits | Editing items with a non-empty Store & Forward can break the file | Only edit at lag ≈ 0 (S9) |
| PostgreSQL is now on the ingest path | PostgreSQL down = nothing ingested (Store & Forward holds it) | That is the design; monitor disk |
| Time zone | DataLogger may write local time | Fix once in the ingestor after S1 |
| Paid plug-ins after the trial | DataLogger + IoT Gateway | Get a price before committing |
| Tests | Landing SQL can't run on H2 | Keep SQL trivial; test ingestor logic on H2 with the same table; run the spike against the real PostgreSQL |
| Shadow period | A second Influx table | Drop after cutover |

### 8.1 `AGENTS.md` "Known data-loss gaps" after v6

| Gap | Status |
|---|---|
| Alert persistence failure (Postgres down) | **Remove row**: fixed by outbox + spool (already in code) |
| Broker overflow | **Remove row**: the broker is live-only |
| Kepware → broker leg | **Replace** with "Store & Forward overflow beyond max size" |
| Mosquitto crash | **Remove row**: live-only |
| Malformed payload | **Change** to "`UNKNOWN_ITEM` rows: ingested but not written to Influx" (or decide to dead-letter them) |
| **New:** Kepware restart | No reading taken while Kepware is down; recorded as `GAP_UNRECOVERABLE` |
| **New:** stale rows skip alerts | Depends on §9 Q1b (drained late data does raise alerts, §3.4) |

---

## 9. Open questions

1. ~~**Late data and alerts:** evaluate alerts for drained data with `late=true`?~~ **Decided: yes** (§3.4).
   1b. **Stale rows** (older than the cache): keep "written, no alert", or evaluate them too?
2. **Tags per device and change rate in production?** (Decides narrow vs wide fallback and group count.)
3. **Can the real PLCs expose a counter?** (Exact gap measurement.)
4. **Landing retention:** 14 days proposed. Is that longer than the longest outage plus drain time you
   expect?
5. **Live payload formats:** does anything besides IoT Gateway publish to the broker (ThingWorx/relay
   formats in `KepwarePayloadParser`)?
6. **MQTT live session:** switch to clean session + auto-ack (recommended), or keep as is?
7. **`UNKNOWN_ITEM` rows:** ingest-and-ignore, or dead-letter?

---

## 10. Agent task (for phase 1 onward)

```markdown
# TASK: Implement docs/datalogger-architecture-v6.md, one phase at a time.
- Branch `feat/datalogger-storage`. No new deployable services. No Docker.
- Stop and report at the end of each phase. Small commits; `.\mvnw.cmd test` green after each.
- Never create or change anything outside the project folder (database roles, Kepware groups,
  relay_db, Mosquitto config): list the exact action and ask.
- Phase 1 starts by deleting edge-relay: §6.1 rows marked phase 1, in its own commit, after reporting
  devices onboarded with the EDGE_RELAY agent (§4). Build + tests green before going on.
- Phase 1 (demo first, no scale work): infra SQL script for telemetry_landing; TelemetryIngestor
  (§3.3, all pending rows per tick, no batch limit) writing device_telemetry_v2 with today's tag set;
  separate live cache; PipelineHealthMonitor + log markers (§3.8); demo watcher
  infra/demo/demo-watch.ps1 (demo-data-loss.md §3); crash-point flag `demo.crash-point`, off by default;
  `late` flag on alert_events + API + bridge payload (§3.4). No housekeeping, no deletes.
  Tests on H2: grouping by (device, ts), claim + rollback + re-claim, Influx failure rollback,
  alert rollback + rehydrate, late flag (drained episode opens and closes with reading times),
  UNKNOWN_ITEM.
- Items in §11 are out of scope until the demo is approved.
- Phase 3 (after shadow approval): cutover per §4.
- Phase 4: removal map §6.1 rows marked phase 4; add the cutover to the phase 1 ADR; update AGENTS.md (architecture, invariants, gap table §8.1,
  log markers) and the `kepware-datalogger-storage` skill; remove the "current state" transition notes.
- Final report: files deleted / changed / added, open questions.
```

---

## 11. Later: scale and operations work (after the demo is approved)

Phase 1 only proves that no data is lost, on 3–5 assets. These items are real work for production,
deliberately left out until then:

| Item | Why it can wait | When it is needed |
|---|---|---|
| Batch limit in the ingest loop (e.g. 500 rows per transaction) | 4 assets after a 5 min outage ≈ 3,600 rows: one transaction is fine | Many assets or long outages (one huge transaction after a long drain) |
| Narrow insert rate (spike S3) and the wide-format fallback | A few rows per second in the demo | Production tag count and change rate (Q2) |
| Splitting log groups (by wave or size) | One group per publish mode is enough | When one group can't keep up |
| Housekeeping and retention guard (§3.9) | The demo landing table stays small; deleting nothing is safest | Before running for weeks |
| Partitioning `telemetry_landing` | Small table | ~50 M rows or slow deletes |
| Store & Forward max size (spike S6) | Demo outages are minutes long | Sets the real "no loss" limit for production |
| 4 h soak test (spike S7) | – | Before production |
| Onboarding through the Configuration API (spike S8) | Demo groups are set up by hand | When onboarding must be automatic |

---

## Sources

- PTC: DataLogger product page (ODBC, Store & Forward, Configuration API): https://www.ptc.com/en/store/products/kepware/advanced-plug-ins/datalogger
- PTC CS335439: DataLogger best practices (one-at-a-time inserts, no DB confirmation): https://www.ptc.com/en/support/article/CS335439
- PTC CS321247: DataLogger with Store & Forward stops on query error: https://www.ptc.com/en/support/article/CS321247
- DataLogger manual (wide vs narrow, Store & Forward file errors, incompatible log item list): https://help.softwaretoolbox.com/hubfs/faq/files/documentation/topserver/datalogger-manual.pdf
- PostgreSQL: row must fit in one 8 KB page for non-TOASTable columns; 1,600-column limit: https://www.postgresql.org/docs/current/limits.html
