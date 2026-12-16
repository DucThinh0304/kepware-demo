# Kepware → Mosquitto → Spring with a DataLogger Safety Net (v7)

> Status: **current design** (16 Dec 2026). Replaces v1–v6.
> Fixed decisions: edge-relay is removed; Kepware DataLogger + Store & Forward is used;
> **Kepware → Mosquitto → Spring is the main path**, DataLogger is a second, independent path that fills
> anything the MQTT path loses; Spring forwards to a separate (external) Mosquitto.
> Everything runs on one Windows machine. No new deployable services. No Docker.
> Demo first: prove no data loss on 4 Simulator assets. Scale work comes later (§10).
> Demo guide: [demo-data-loss.md](demo-data-loss.md). Decision record: [adr/0001-datalogger-storage-path.md](adr/0001-datalogger-storage-path.md).

---

## 0. TL;DR

- **Two independent paths into one inbox.** IoT Gateway → Mosquitto → Spring, and DataLogger (Store &
  Forward) → PostgreSQL. Both put readings into `telemetry_landing`.
- **One writer.** `TelemetryIngestor` keeps the first copy of each reading (`item_id` + Kepware
  timestamp) and writes InfluxDB, alerts and the external outbox in one transaction.
- **Any single failure loses nothing** (§3); the demo shows which path saved each window.
- **Main risk:** both paths must carry the same Kepware timestamp for a reading (spike S1b).

---

## 1. Current state of the code (16 Dec 2026)

Already built (the earlier DataLogger-only step):

| Built | Where |
|---|---|
| edge-relay removed (module, relay client, onboarding branch, backfill); gap detection kept | `GapDetectionBackfillService` |
| Landing table SQL (`telemetry_landing`, no `source` column yet) | `infra/postgres/001-telemetry-landing.sql` |
| `TelemetryIngestor`: claim pending rows, group by (device, ts), own `ingestorSnapshotCache`, synchronous Influx write, strict alert evaluation, mark ingested, one transaction; rollback + backoff; rehydrate alerts after rollback | `TelemetryIngestor`, `DataLoggerConfig`, `datalogger.*` |
| Writes `device_telemetry_v2` (`datalogger.influx-table`) | `application.yml` |
| Unknown items → `./dead-letter/unknown-items.jsonl` | `datalogger.unknown-item-dead-letter-file` |
| Late alerts (`late=true`, `alerts.late-threshold-seconds: 60`) | `AlertEvaluationService`, `AlertEventEntity` |
| `PipelineHealthMonitor` (path states, log markers) | `PipelineHealthMonitor` |
| Crash flag `demo.crash-point` (`AFTER_INFLUX`, `BEFORE_COMMIT`) | `DemoProperties` |
| Demo watcher | `infra/demo/demo-watch.ps1` |

v7 phase 1 progress: `002` SQL written; the MQTT inbox is built (MQTT no longer writes InfluxDB or
evaluates alerts, so the ingestor is already the only alert evaluator); `reading_key` dedup, reorder
window, `DEDUP_VALUE_MISMATCH` and `GAP_FILLED` are built. Spike S1b passed on the dev machine (100% exact
timestamp match) once both paths read one device poll and MQTT sends on change only (demo guide §2).
Still to build: snapshot outbox, path names and watcher changes.

---

## 2. Architecture

```
Kepware Simulator devices DEMO01..DEMO04 (channel = device = DEMOxx, group Monitored)
   │
   ├─ IoT Gateway MQTT (QoS 1) ─> Mosquitto :1883 ─> Spring MqttInboxAdapter
   │                                                   insert rows (source=MQTT) -> COMMIT -> ack
   │                                                   + live-view cache (in memory)
   │
   └─ DataLogger (narrow, Store & Forward ON) ──────> PostgreSQL telemetry_landing (source=DATALOGGER)
                                                              │
Spring TelemetryIngestor (every 1 s, one transaction)        │
   claim pending rows older than the reorder window (2 s) <──┘
   keep first copy per (item_id, item_ts) -> reading_key        (duplicates: DEDUP_SKIPPED)
   group by (device, item_ts) -> ingestorSnapshotCache
   -> InfluxDB (device_telemetry_v2 until the switch, then device_telemetry)
   -> AlertEvaluationService.evaluateStrict -> alert_events (late=true if old)
   -> external_mqtt_outbox (snapshots + alerts)
   -> mark rows ingested -> COMMIT

ExternalMqttBridgeService (existing): external_mqtt_outbox -> external Mosquitto :1884
```

---

## 3. Every single failure is covered

| Down | MQTT path | DataLogger path | Result |
|---|---|---|---|
| Mosquitto (stopped or crashed) | Lost while down (a crash also loses up to `autosave_interval` seconds) | **Keeps every reading** | No loss: window filled from DataLogger |
| Spring | Broker queues QoS 1 messages (persistent session) | Rows pile up in landing | No loss: both deliver on restart; duplicates skipped |
| PostgreSQL | Adapter can't insert → **doesn't ack** → broker holds messages | **Store & Forward on disk** | No loss: both drain when PostgreSQL is back |
| InfluxDB | Rows wait in landing | Rows wait in landing | No loss: ingestor retries, then drains |
| IoT Gateway agent stopped | Lost | **Keeps every reading** | No loss |
| DataLogger stopped / blocked | **Keeps every reading** | Lost | No loss |
| Kepware itself | Nothing read | Nothing read | **Gap**, recorded as `GAP_UNRECOVERABLE` |
| Two at once (e.g. Mosquitto + PostgreSQL) | Lost | Store & Forward holds | No loss as long as one path survives |

Remaining limits: broker queue size (`max_queued_messages`) and Store & Forward max size. Past both,
readings are lost. Listed in the `AGENTS.md` gap table.

---

## 4. Key pieces

### 4.1 Landing table

`001-telemetry-landing.sql` (built) plus a new idempotent `002-landing-source-and-dedup.sql`:

```sql
ALTER TABLE telemetry_landing ADD COLUMN IF NOT EXISTS source text NOT NULL DEFAULT 'DATALOGGER'; -- 'MQTT' | 'DATALOGGER'
ALTER TABLE telemetry_landing ADD COLUMN IF NOT EXISTS duplicate boolean;                          -- set by the ingestor

CREATE TABLE IF NOT EXISTS reading_key (          -- written only by the ingestor
  item_id    text         NOT NULL,
  item_ts    timestamp(3) NOT NULL,
  source     text         NOT NULL,
  landing_id bigint       NOT NULL,
  PRIMARY KEY (item_id, item_ts));
```

- DataLogger never writes `source`, so its rows get the default. Still **no trigger and no constraint**
  that a DataLogger insert can hit: the only acceptable insert failure is the database being down.
- Both scripts are applied by hand with the owner's approval (outside the project).

### 4.2 MQTT inbox adapter (reuses the existing MQTT code)

- Keeps `cleanSession=false`, the fixed `mqtt.client-id`, QoS 1 and manual acks.
- Per message: parse with `KepwarePayloadParser` → one landing row per value with
  **`item_ts` = the value's own `t`** (not the payload's publish `timestamp`), **`item_id` = the
  payload's full tag path `id`** (same string DataLogger logs; `<channel>.<device>.Monitored.<tag>` only
  when the payload has no `id`), `source='MQTT'` → commit → ack. Booleans land as `str_value`
  `'true'`/`'false'`; bad quality as `quality=0` with no value.
- PostgreSQL down: the insert is retried with backoff (0.5 s → 30 s) and the message stays un-acked, so
  the broker holds it and everything behind it. On shutdown it gives up without an ack (`MQTT_INBOX`).
- Unparseable payloads: raw dead-letter file, then ack (unchanged).
- Updates the in-memory live-view cache (separate from `ingestorSnapshotCache`; never writes InfluxDB).
- `TelemetryProcessingService` stops writing InfluxDB and stops evaluating alerts.

### 4.3 Duplicate check

Each reading normally arrives twice, plus possible Store & Forward replays.

```sql
INSERT INTO reading_key (item_id, item_ts, source, landing_id)
SELECT item_id, item_ts, source, id FROM <claimed rows>
ON CONFLICT DO NOTHING
RETURNING landing_id;     -- new readings; every other claimed row is a duplicate
```

- Duplicates: `duplicate=true`, `ingested_at=now()`, logged `DEDUP_SKIPPED source=<path>`.
- Same key but a different value: `DEDUP_VALUE_MISMATCH` (the paths disagree; investigate). DataLogger
  writes values as text with about 6 significant digits, so numbers match within a relative 1e-5.
- Key check: one query per batch against `reading_key`, then a plain insert of the new keys (no
  `ON CONFLICT ... RETURNING`, so H2 tests run the same code).
- Depends on both paths giving the same `item_ts` (spike S1b). If not: stop and decide (key on `seq`
  for the demo only, or DataLogger-only storage).
- `shortcut: reading_key is never cleaned in phase 1, add retention with landing housekeeping (§10)`.

### 4.4 Ingest loop (changes to what's built)

1. **Reorder window:** claim only rows inserted more than 2 s ago (`datalogger.reorder-window-ms`), so a
   DataLogger copy that fills an MQTT gap is usually sorted in time order with its neighbours.
2. **Duplicate check** (§4.3) before building snapshots (replaces the in-batch-only dedup).
3. **Outbound:** each snapshot and alert is also inserted into `external_mqtt_outbox` in the same
   transaction. Payloads carry `device`, `ts` and `seq` so a consumer can drop repeats.

Unchanged rules: Influx write before commit; retryable failure → rollback + backoff (0.5 s → 30 s);
non-retryable 4xx → `./dead-letter/telemetry.lp`; alert errors roll back; failed commit → rehydrate alert
state; never delete pending landing rows; keep the Influx tag set (`channel`, `device`, `publish_mode`,
`serial_number`, `device_type`, `device_name`).

A gap-filling reading older than the cache is still written to InfluxDB but skips alerts
(`INGEST_STALE_NO_ALERT`, open question Q1).

### 4.5 External Mosquitto (kept small)

Existing `ExternalMqttBridgeService` and its PostgreSQL outbox; separate broker on `:1884`
(`infra/windows-server/mosquitto-external-sim.conf`). Topics `kepware/external/telemetry` and
`kepware/external/alerts`. External broker down: outbox rows wait and drain in order. Storage is not
affected.

### 4.6 Late alerts (built)

Data drained after an outage raises alerts marked `late=true` when the reading is more than 60 s older
than evaluation time. Open/close use reading timestamps.

### 4.7 Log markers

Built: `PIPELINE_STATUS`, `PATH_STATE_CHANGE`, `LANDING_LAG`, `INGEST_BATCH`, `INGEST_RETRY`,
`INGEST_LATE_DATA`, `INGEST_STALE_NO_ALERT`, `DEDUP_SKIPPED`, `UNKNOWN_ITEM`, `SEQ_TRACK`,
`SEQ_CONTINUITY`, `SEQ_RESET`, `GAP_UNRECOVERABLE`, `ALERT_OPENED`, `ALERT_CLOSED`.
New in v7: `MQTT_INBOX` (inserted / acked / not acked), `DEDUP_VALUE_MISMATCH`,
`GAP_FILLED device=… from=… to=… source=DATALOGGER`, `OUTBOX_PENDING`.
Path states: `MQTT`, `DATALOGGER` (was `LANDING`), `INGEST`, `EXTERNAL`; values `HEALTHY`, `DOWN`,
`BACKING_UP`, `DRAINING`. Add a new marker only together with this list.

---

## 5. Demo

See [demo-data-loss.md](demo-data-loss.md): Kepware Simulator, 4 assets, scenarios Mosquitto / Spring /
PostgreSQL / InfluxDB down (+ optional external Mosquitto and Kepware restart), watcher with a
per-path column, proof queries.

---

## 6. Phases from here

| Phase | Work | Done when |
|---|---|---|
| **0. Spike** (≈1 day, on the demo machine) | S0 connections per log group; S1 landing row types and timestamp zone; **S1b same reading: IoT Gateway `t` = DataLogger timestamp to the ms**; S2 narrow logs only changes; S4 PostgreSQL down 5 min drains; S5 Kepware restart while PostgreSQL down; **S10** does this Kepware's IoT Gateway MQTT agent have its own Store & Forward? (bonus; not relied on) | S1b passes |
| **1. v7 changes** | `002` SQL; MQTT inbox adapter; ingestor reorder window + `reading_key` dedup + outbox; only the ingestor evaluates alerts; new markers; watcher per-path column and external broker check; H2 tests | Build + tests green |
| **2. Demo** | Scenarios in the demo guide | Every window shows `✔ RECOVERED` |
| **3. Switch** | Ingestor writes `device_telemetry` (`datalogger.influx-table`); remove the unused batched InfluxDB snapshot writer | Dashboards, export and alerts read the new data |

No rollback switch to the old direct MQTT → InfluxDB write: it was removed in phase 1. If the ingestor
must be paused, set `datalogger.enabled=false`; both paths keep landing rows and nothing is lost.

---

## 7. Outside the project folder (owner runs or approves)

Running `001`/`002` SQL; creating the `datalogger` role; DataLogger log groups and the Store & Forward
folder; IoT Gateway agent settings; Mosquitto configs (local and external); dropping the old `relay_db`.

---

## 8. Trade-offs and known gaps

| Item | Detail |
|---|---|
| Two copies of every reading | About 2× PostgreSQL inserts; fine for the demo, measure before production |
| Duplicate check depends on identical timestamps | Spike S1b decides |
| Latency | MQTT → landing is immediate; reorder window 2 s + 1 s tick ≈ 3 s to InfluxDB; live view instant |
| Gap-filled readings older than the cache skip alerts | Logged; open question Q1 |
| Broker settings matter again | Persistence on, queue sized; but one failing path alone loses nothing |
| Kepware restart | Gap on both paths; recorded, not hidden |
| DataLogger + IoT Gateway are paid plug-ins after the trial | Price before production |

---

## 9. Open questions

1. Gap-filled or stale readings older than the cache: keep "stored, no alert", or evaluate them too?
2. Production tags per device and change rate (sizes the double-insert load).
3. Can real PLCs expose a counter like `seq`?
4. Landing / `reading_key` retention (14 days proposed).
5. MQTT live payload formats other than IoT Gateway's: still needed?

---

## 10. Later: scale and operations (after the demo)

Batch limit per transaction; insert-rate test and the wide-format fallback; splitting log groups;
housekeeping (delete ingested landing rows and old `reading_key` rows past retention, never pending
rows); partitioning; Store & Forward and broker queue sizing (spike S6) with disk alarms; 4 h soak; onboarding
DataLogger items through the Configuration API.

---

## 11. Agent task

```markdown
# TASK: Implement phase 1 of docs/datalogger-architecture-v7.md (§6).
- Work on main; small commits; `.\mvnw.cmd test` green after each; no Claude co-author line.
- Read AGENTS.md, this doc, docs/demo-data-loss.md and the kepware-datalogger-storage skill first.
- Write infra/postgres/002-landing-source-and-dedup.sql (idempotent); don't run it.
- MQTT inbox adapter (§4.2), ingestor changes (§4.4), only the ingestor evaluates alerts,
  outbox to the external broker (§4.5), new log markers (§4.7), watcher updates (demo guide §3).
- Tests on H2: MQTT insert then ack / no ack when insert fails; dedup across sources;
  DEDUP_VALUE_MISMATCH; reorder window; outbox rows in the same transaction; no double alerts.
- Don't touch anything outside the project folder; give me the exact command instead.
- Stop and report when done.
```

---

## Sources

- PTC: DataLogger product page (ODBC, Store & Forward, Configuration API): https://www.ptc.com/en/store/products/kepware/advanced-plug-ins/datalogger
- PTC CS335439: DataLogger best practices (one-at-a-time inserts, no DB confirmation): https://www.ptc.com/en/support/article/CS335439
- PTC CS321247: DataLogger with Store & Forward stops on query error: https://www.ptc.com/en/support/article/CS321247
- DataLogger manual (wide vs narrow, Store & Forward file errors, incompatible log item list): https://help.softwaretoolbox.com/hubfs/faq/files/documentation/topserver/datalogger-manual.pdf
