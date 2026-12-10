---
name: kepware-telemetry-durability
description: >-
  Reference and verification guide for no-data-loss telemetry and alert hardening
  (BatchWriter, InfluxDbTelemetryService, TelemetryProcessingService, KepwarePayloadParser,
  DeviceSnapshotCache, AlertEvaluationService, AlertStorageDispatcher, InfluxDbAlertStorageService),
  raw/LP dead-letter inspect and replay, gap detection with ThingWorx DB backfill, health metrics,
  and the Pro/Con fault-injection test suite (P1-P6, C1-C9). Use whenever working on
  data-durability guarantees, outboxes, event-time ordering, DLQ replay, or outage testing.
---

# Telemetry & Alert Durability Hardening & Testing

Use this reference before changing anything on the telemetry, alert persistence, dead-letter, gap backfill, or fault-testing path.

## 1. Durability Contract & Existing Protections

- **MQTT session & acks** (`MqttSubscriberService`): `cleanSession=false` with fixed `mqtt.client-id`; `setManualAcks(true)` sends `PUBACK` (`messageArrivedComplete`) only after `BatchWriter` confirms storage (including empty-row messages so acks keep arrival order).
- **Batched InfluxDB telemetry writer** (`BatchWriter` + `InfluxDbTelemetryService`): bounded queue (`queue-capacity`, back-pressure instead of dropping), exponential backoff retry (`0.5s -> 30s`), and final shutdown attempt (un-acked messages redeliver on restart).
- **Poison-pill isolation**: HTTP 4xx schema/type conflicts route to `./dead-letter/telemetry.lp` (`influxdb.dead-letter-file`) before acking; if writing the dead-letter file fails, the batch retries instead of acking.
- **Idempotent keys**: InfluxDB `device_telemetry` rows are keyed by table + tags + timestamp (replays overwrite); PostgreSQL `alert_events` uses `uq_alert_events_rule_asset_time` on `(rule_id, channel_name, asset_name, triggered_at)`.

## 2. Spring Boot Hardening Checklist (Target Estimate Scope)

1. **`KepwarePayloadParser` ThingWorx format + backward compatibility**:
   - Parse ThingWorx MQTT JSON format while maintaining full backward compatibility with the existing Kepware IoT Gateway narrow JSON format.
2. **Event-time ordering & startup hydration (`DeviceSnapshotCache` & `AlertEvaluationService`)**:
   - **Newest-wins by tag timestamp (`"t"`)** in `DeviceSnapshotCache` so replayed historical readings never overwrite newer live tag values, while historical rows still write to InfluxDB at their original `"t"`.
   - **Hydrate `DeviceSnapshotCache` on startup** from each registered device's latest InfluxDB row so `telemetry.require-complete-snapshot: true` does not drop `ON_CHANGE` updates (`skippedIncomplete`) after a Spring restart.
   - Add an event-time ordering guard in `AlertEvaluationService` to **prevent replay flapping** on out-of-order or historical readings, and hydrate active alert state from Postgres on startup.
3. **Two-tier alert durability (`AlertStorageDispatcher` & `InfluxDbAlertStorageService`)**:
   - Write failed Postgres alerts to a local append-only disk spool (**`./dead-letter/alerts-outbox.jsonl`**) while PostgreSQL itself is unreachable, draining into the **PostgreSQL alert outbox/retry table** once Postgres recovers (idempotent via `uq_alert_events_rule_asset_time`).
   - Route `InfluxDbAlertStorageService` writes (`asset_alerts`) through a retryable **`BatchWriter` + `.lp` dead-letter fallback** instead of single-shot `writePoint` so InfluxDB outages never drop alerts.
   - Note for ThingWorx upstream cursoring: ThingWorx's `lastPubTime` cursor must use **DB insertion time / monotonic ID** (never raw sensor `event_time`) so late Kepware Store & Forward rows are never skipped.
4. **Raw MQTT dead-letter & `.lp` DLQ inspect/replay support**:
   - Save unparseable MQTT payloads to **`./dead-letter/raw-mqtt.log`** before acking (never ack if the file write fails).
   - Add **`.lp` DLQ inspect/replay support** for `./dead-letter/telemetry.lp`.
5. **Scheduled gap detection & ThingWorx DB backfill**:
   - Run a scheduled **gap-detection job on InfluxDB (`CYCLE` devices)** using `LAG(time)` and automatically **backfill missing windows from `ThingWorx DB`** (which retains 7–30 days of history).
6. **Health & monitoring metrics**:
   - Expose **MQTT status** (local & external), **sync lag**, **`queuedMessages`**, **`deadLetteredWrites`**, **alert failures**, and **gaps**.

## 3. QA / Pro & Con Fault-Injection Test Suite

Configure deterministic Kepware Simulator devices so missing ticks cannot hide behind duplicates:
- **Sequence device (`CYCLE`, 1s):** 10 tags including a strictly monotonic `RAMP` counter (`+1` per 1s).
- **Alert device (`CYCLE`, 1s):** sawtooth/ramp tag crossing threshold (`> 80`) and recovering (`< 50`) every 30s.
- **Sparse device (`ON_CHANGE`):** 10 tags where only 1 tag changes every 10s.
- **Scale generator:** 50–200 devices × 10 tags @ 1s (e.g., `Limit_Test`-style Simulator profiles).

Required QA coverage (Mosquitto killed, Spring killed, ThingWorx down, InfluxDB/Postgres down, WAN cut, duplicate replay) mapped in [docs/thingworx-architecture-showcase.md](../../../docs/thingworx-architecture-showcase.md):
- **Pro tests (`P1`–`P6`)**: `P1` Local Mosquitto stopped (5 min); `P2` ThingWorx Server down (3 min, Kepware S&F disk cache); `P3` Spring killed / InfluxDB 3 down / WAN cut (`8883` blocked); `P4` Compound Mosquitto + InfluxDB outage + ThingWorx DB gap backfill; `P5` Poison-pill 4xx + unparseable MQTT -> `raw-mqtt.log` & `.lp` DLQ inspect/replay; `P6` Duplicate replay idempotency & cross-store reconciliation (`ThingWorx DB` vs `InfluxDB 3`).
- **Con tests (`C1`–`C9`)**: `C1` Mosquitto killed (`taskkill /F`) 5s autosave blind spot (without vs. with **`25s` overlap replay**); `C2` Mosquitto RAM `max_queued_messages` (`400000`) silent drop cliff; `C3` Out-of-order replay, delayed alerts & replay flapping; `C4` 5-hop p50/p95/p99 latency tax & sync lag; `C5` Single-host CPU/RAM footprint & 3×–4× SSD write amplification; `C6` PostgreSQL outage caveat on PG alert outbox/retry table; `C7` Cold-start `ON_CHANGE` skip after Spring restart; `C8` Dual control-plane drift & mid-outage S&F tag edits; `C9` Single Windows Server OS SPOF boundary.

### Verification Queries & Checks (Run After Every Fault Test)

```sql
-- Prove zero missing monotonic ticks AND zero time gaps in InfluxDB 3
SELECT device, time, prev_time,
       time - prev_time AS time_gap,
       metric_01, prev_val,
       metric_01 - prev_val AS seq_delta
FROM (
  SELECT device, time, metric_01,
         LAG(time) OVER (PARTITION BY device ORDER BY time) AS prev_time,
         LAG(metric_01) OVER (PARTITION BY device ORDER BY time) AS prev_val
  FROM device_telemetry
  WHERE publish_mode = 'CYCLE' AND time >= now() - INTERVAL '30 minutes'
) t
WHERE (time - prev_time) > INTERVAL '2 seconds'
   OR (metric_01 - prev_val) <> 1
ORDER BY time ASC;
```

- **Gap & Sequence:** `0` rows returned above (`gaps == 0` in metrics).
- **Duplicate Replay:** `COUNT(*) = COUNT(DISTINCT time)` per device; no alert flapping.
- **Alerts:** `expected_crossings` matches PostgreSQL `alert_events` and InfluxDB `asset_alerts`; `alertFailures == 0` after recovery.
- **Dead-letter:** `0` unexpected entries in `./dead-letter/telemetry.lp` and `./dead-letter/raw-mqtt.log`.

## 4. Machine Security & Storage Paths

- Inside this project folder, reuse existing directories (`./dead-letter/`, `./alert-rules/`, `./device-templates/`).
- **Never** invent, probe, create, or modify paths, configs, services, or firewall rules outside the current project folder—always follow the user's existing machine storage locations and **ask the user first** before proposing or touching any external location.

## 5. Canonical Files & Docs

- Code: `src/main/java/com/fpt/kepware/service/MqttSubscriberService.java`, `BatchWriter.java`, `InfluxDbTelemetryService.java`, `TelemetryProcessingService.java`, `KepwarePayloadParser.java`, `DeviceSnapshotCache.java`, `alert/AlertEvaluationService.java`, `alert/AlertStorageDispatcher.java`, `alert/InfluxDbAlertStorageService.java`
- Docs: [docs/data-durability.md](../../../docs/data-durability.md), [docs/thingworx-architecture-showcase.md](../../../docs/thingworx-architecture-showcase.md), [docs/durability-options/README.md](../../../docs/durability-options/README.md)
- Tests (offline H2): `.\mvnw.cmd test`
