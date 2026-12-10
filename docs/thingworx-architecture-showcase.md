# ThingWorx + Mosquitto + Spring Boot: Data-Loss-Prevention Architecture Showcase

> **Scope & Status:** Architecture blueprint, trade-off analysis, component-by-component build plan aligned with the 14-item implementation estimate, and fault-injection test suite for end-to-end telemetry and alert durability on a single Windows Server host. Kepware host failure is explicitly out of scope (assumed mitigated only by PLC/device-side buffering).

---

## Executive Summary

This architecture extends the current Kepware -> Mosquitto -> Spring Boot -> InfluxDB 3 pipeline by placing **Kepware's ThingWorx Native Interface (with disk-backed Store & Forward)** and a **ThingWorx Server + PostgreSQL database (7–30 day history retention)** upstream of Local Mosquitto, while adding **Spring Boot durability hardening (event-time ordering, alert outbox/retry, raw & `.lp` DLQ tooling, InfluxDB gap detection + ThingWorx DB backfill)** and a **firewall-isolated External Mosquitto bridge** with a separate cursor/queue.

The core promise is **zero silent loss of any reading Kepware successfully polls**: every hop persists or retains data on disk/session storage until the next hop explicitly confirms receipt, and any 5s broker crash gap or downstream gap is covered by ThingWorx's **`25s` reconnect overlap replay** and Spring's **scheduled ThingWorx DB backfill**. At the same time, introducing ThingWorx and an extra PostgreSQL database on the same Windows Server adds measurable latency, write amplification, resource overhead, and operational complexity—all of which the test suite below is designed to prove or expose objectively.

---

## 1. Target Architecture

```mermaid
flowchart LR
    PLCS["Device / PLCs"] <-->|"Read, OPC UA write"| KEP["Kepware (ThingWorx Interface + Win Auto-Restart)"]

    subgraph WIN["Windows Server"]
        direction TB
        KEP -->|"Saves when down (chronological)"| SF["Disk Buffer (Store & Forward)"]
        SF --> TWX["ThingWorx Server (AppKey + OS Auto-Restart)"]
        TWX <-->|"Save / Read 7-30d (25s overlap replay)"| TWXDB[("ThingWorx DB (PostgreSQL)")]
        TWX -->|"Pub QoS 1 (DB insert-time / ID cursor)"| MOSQ["Local Mosquitto (SSD, 400k queue, inflight 20, Autosave 5s)"]
        MOSQ -->|"Save session"| MOSQDB[(".db file")]
        MOSQ -->|"Sub QoS 1 (manual ack)"| SPRING["Spring Boot (Event-Time + Hydration + Gap Backfill)"]
        SPRING -->|"Config via REST, OPC UA"| KEP
        SPRING -->|"Create/Bind Things via REST"| TWX
        SPRING <-->|"Gap backfill (CYCLE)"| TWXDB
        SPRING <--> PG[("PostgreSQL (Alerts Outbox/Retry & Assets)")]
        SPRING <--> RULES["rules / CSV"]
        SPRING <-->|"Batch (1s or 1000 rows, telemetry & alerts)"| INFLUX[("InfluxDB 3")]
        SPRING -->|"4xx / raw / alert spool"| DLQ[".lp, raw-mqtt.log, alerts-outbox.jsonl"]
        DLQ -->|"inspect / replay / drain"| INFLUX
    end

    SPRING <-->|"Pub / Sub TLS (separate cursor/queue)"| FW["Firewall"]
    FW <-->|"Pub / Sub"| EXTMQTT["External Mosquitto"]
```

### Hop-by-Hop Durability Chain

Each hop retains ownership of a reading until the next hop confirms durable acceptance:

| Hop | Producer -> Consumer | Buffer / Persistence Mechanism | Confirmation Signal |
|---|---|---|---|
| **1** | Kepware (ThingWorx Interface) -> ThingWorx Server | Local **Disk Buffer (Store & Forward)** with chronological replay + Windows service auto-restart | ThingWorx AlwaysOn ack (AppKey auth) after DB commit |
| **2** | ThingWorx Server -> ThingWorx DB (PostgreSQL) | Transactional PostgreSQL history/outbox (**7–30 day retention**) + OS auto-restart | SQL transaction commit |
| **3** | ThingWorx Server -> Local Mosquitto | Saved `lastPubTime` cursor by **DB insert time / monotonic ID** (never raw sensor `event_time`) + **`25s` overlap replay** on Mosquitto reconnect (`kepware/cycle`, `kepware/onchange`) | MQTT `PUBACK` (QoS 1) from Local Mosquitto |
| **4** | Local Mosquitto -> Spring Boot | Persistent session (`cleanSession=false`), `max_queued_messages 400000`, `max_inflight_messages 20`, SSD `.db` (`autosave_interval 5s`) + auto-restart | Manual `PUBACK` (`messageArrivedComplete`) from Spring |
| **5** | Spring Boot -> InfluxDB 3 | `BatchWriter` bounded queue for **both `device_telemetry` and `asset_alerts`** (back-pressure, 1s / 1000 rows, backoff 0.5s -> 30s) + scheduled `CYCLE` gap detection & **ThingWorx DB backfill** | HTTP `204` from `writePoints`; 4xx rows go to `./dead-letter/telemetry.lp` (with inspect/replay support) and parse errors to `./dead-letter/raw-mqtt.log` |
| **6** | Spring Boot -> PostgreSQL (Alerts & Assets) | Local disk spool (`./dead-letter/alerts-outbox.jsonl`) when Postgres is unreachable -> drains into **PostgreSQL alert outbox/retry table** on recovery + startup active-latch hydration | SQL commit (idempotent via `uq_alert_events_rule_asset_time`) |
| **7** | Spring Boot <-> External Mosquitto (via Firewall) | Separate TLS Paho client with **isolated cursor/queue** so WAN drops never block local writes | `deliveryComplete` (`PUBACK`) for `Pub`; manual ack after idempotent execution for `Sub` |

---

## 2. Gap Analysis: Current Repo vs. Target Architecture

| Layer in Diagram | Current State in Repo | Target State | Gap to Build |
|---|---|---|---|
| **Kepware -> Disk S&F -> ThingWorx** | Kepware IoT Gateway MQTT client (`AutoMqttCycle` / `AutoMqttOnChange`), no verified disk buffer | Kepware **ThingWorx Native Interface** + **Disk S&F** (chronological replay) + **Windows service auto-restart** | Enable ThingWorx Native Interface + S&F + Windows service recovery; adapt onboarding |
| **ThingWorx Server <-> ThingWorx DB -> Local Mosquitto** | Does not exist | ThingWorx Server + PostgreSQL (**AppKey**, **7–30d retention**, **OS auto-restart**), QoS 1 MQTT publisher with **DB insert-time/ID `lastPubTime` cursor** & **`25s` overlap replay** | Set up ThingWorx Server + DB, AppKey, retention policy, QoS 1 publisher, and reconnect overlap replay |
| **Local Mosquitto (`autosave_interval 5s`, SSD)** | Documented in [data-durability.md](data-durability.md) (`autosave_interval 10`), not yet enforced | `persistence true`, `autosave_interval 5s`, `max_queued_messages 400000`, `max_inflight_messages 20`, **SSD**, **auto-restart** | Apply `mosquitto.conf` on SSD, configure Windows Service recovery |
| **Spring `KepwarePayloadParser` & Event-Time Ordering** | Parses Kepware narrow JSON only; `DeviceSnapshotCache` merges by arrival order and starts empty on reboot; `AlertEvaluationService` has no replay-flapping guard | `KepwarePayloadParser` parses **ThingWorx MQTT JSON + backward-compatible Kepware JSON**; newest-wins by tag timestamp + **startup hydration** from InfluxDB in `DeviceSnapshotCache`; replay-flapping guard in `AlertEvaluationService` | Update parser, add per-tag event-time tracking + cold-start `ON_CHANGE` hydration in snapshot cache, add alert evaluation event-time guard |
| **Spring `DeviceOnboardingService`** | Provisions Kepware channels/devices/tags/IoT Gateway MQTT items + PostgreSQL registry | Also **creates/binds onboarded devices in ThingWorx via REST API** | Add ThingWorx REST client integration to `DeviceOnboardingService` |
| **Spring Alert Outbox & InfluxDB Alert Durability** | Postgres alert write failures in `AlertStorageDispatcher.java` are logged and dropped; `InfluxDbAlertStorageService.java` uses single-shot `writePoint` | **Local disk spool (`./dead-letter/alerts-outbox.jsonl`)** draining into **PostgreSQL alert outbox/retry table** + `InfluxDbAlertStorageService` routed through retryable `BatchWriter` + `.lp` DLQ | Add local disk spool + Postgres alert outbox/retry table + route `InfluxDbAlertStorageService` via `BatchWriter` |
| **Spring Dead-Lettering & Gap Backfill** | `./dead-letter/telemetry.lp` write-only (no inspect/replay endpoint); parse errors logged & acked; no automated gap-detection or backfill | Save unparseable MQTT payloads to **`./dead-letter/raw-mqtt.log`**; add **`.lp` DLQ inspect/replay** support; scheduled **`CYCLE` gap-detection + backfill from ThingWorx DB** | Add raw DLQ logger, `.lp` inspect/replay service/API, and scheduled InfluxDB gap detector + ThingWorx DB backfill |
| **Spring External Mosquitto & Metrics** | Local MQTT only; `/status` exposes basic counters without sync lag, alert failures, or gap counts | **External Mosquitto `Pub`/`Sub` across firewall with separate cursor/queue**; health/monitoring metrics (MQTT status, **sync lag**, `queuedMessages`, `deadLetteredWrites`, **alert failures**, **gaps**) | Build `ExternalMqttBridgeService` + extend `/status` / health & monitoring metrics |

---

## 3. Pros & Cons Showcase

### Pros (Why This Architecture Is Strong)

| # | Advantage | Mechanism & Operational Value |
|---|---|---|
| **1** | **Eliminates Kepware IoT Gateway's volatile RAM buffer** | Replaces the IoT Gateway's small RAM buffer with Kepware's disk-backed **Store & Forward** plus **ThingWorx DB (7–30d PostgreSQL)**, surviving long ThingWorx or Local Mosquitto outages. |
| **2** | **Vendor-native S&F without custom edge daemon** | Uses Kepware's built-in ThingWorx Interface Store & Forward rather than building and maintaining a bespoke OPC-UA-to-disk collector on the OT host. |
| **3** | **Closes both the 5s broker crash gap and longer silent gaps** | ThingWorx's **`25s` reconnect overlap replay** covers Mosquitto's `autosave_interval 5s` hard-crash window, while Spring's **scheduled InfluxDB gap detection + ThingWorx DB backfill** catches and repairs any remaining `CYCLE` gaps within the 7–30d retention window. |
| **4** | **Full downstream & WAN fault isolation** | Spring crashes (`cleanSession=false`), InfluxDB outages (`BatchWriter` back-pressure), Postgres outages (outbox/retry), and External Mosquitto WAN cuts (separate cursor/queue) are isolated from each other and from local writes. |
| **5** | **Poison-pill isolation with inspect/replay tooling** | Unparseable payloads go to `./dead-letter/raw-mqtt.log` and 4xx schema conflicts go to `./dead-letter/telemetry.lp` with built-in **inspect/replay** support so bad data never wedges healthy devices. |
| **6** | **Independent 7–30 day audit & reconciliation trail** | `ThingWorx DB` acts as an independent upstream source of truth for compliance auditing and automated backfill into `InfluxDB 3`. |

### Cons & Hidden Risks (Real Trade-Offs to Watch)

| # | Trade-Off / Risk | Why It Happens & Impact | Required Mitigation |
|---|---|---|---|
| **1** | **Mosquitto 5s hard-crash blind spot & S&F cursor ordering** | Mosquitto sends `PUBACK` to ThingWorx as soon as a message enters RAM, before the 5s `.db` autosave. An unclean kill loses up to 5s unless ThingWorx replays; also, cursoring by raw sensor `event_time` would skip late-arriving Kepware S&F rows once live ticks advance the cursor. | Implement `lastPubTime` tracked by **DB insert time / monotonic ID** (not sensor `event_time`) + **`25s` overlap replay** on reconnect, and absorb duplicates idempotently in InfluxDB/Postgres. |
| **2** | **Mosquitto RAM queue overflow cliff** | Even on SSD persistence, Mosquitto holds its active queue in RAM. Beyond `max_queued_messages 400000`, Mosquitto silently drops new messages while still returning `PUBACK` to ThingWorx. | Size `400000` against peak rate × outage, monitor `$SYS` / `queuedMessages`, and rely on Spring's ThingWorx DB backfill as safety net. |
| **3** | **Out-of-order replay, delayed alerts & replay flapping** | Replaying buffered historical data alongside live traffic delays real-time alerts until recovery and risks stale values overwriting live state or flapping alert rules. | Newest-wins per-tag timestamp (`"t"`) ordering + startup hydration in `DeviceSnapshotCache`, and event-time guard in `AlertEvaluationService`. |
| **4** | **Alert drops during PostgreSQL or InfluxDB outages** | A PostgreSQL alert outbox/retry table alone cannot accept writes while PostgreSQL itself is unreachable, and single-shot `InfluxDbAlertStorageService.writePoint` drops `asset_alerts` when InfluxDB is down. | Write failed Postgres alerts to **`./dead-letter/alerts-outbox.jsonl`** and drain into the PostgreSQL alert outbox/retry table on recovery; route `InfluxDbAlertStorageService` through retryable `BatchWriter` + `.lp` DLQ. |
| **5** | **5-hop end-to-end latency tax** | Data crosses `Kepware -> ThingWorx -> PG -> Mosquitto -> Spring (1s batch) -> InfluxDB`, adding serialization, DB commit, and batching latency plus harder cross-component debugging. | Track `sync lag` metrics across hops and keep local hops on loopback + SSD. |
| **6** | **Heavy single-host footprint & 3×–4× write amplification** | Running Kepware + ThingWorx + PostgreSQL (7–30d history) + Mosquitto (`autosave_interval 5s`) + Spring + InfluxDB 3 on one Windows Server eats significant RAM/CPU and multiplies SSD writes during recovery drains. | Use SSD storage, isolate `ThingWorx DB` from Spring's DB, and benchmark peak drain ratio (`outage_sec / catchup_sec < 0.25`). |
| **7** | **Single Windows Server SPOF** | All buffers live on the same OS and SSD; an OS crash, storage failure, or forced reboot affects every layer simultaneously. | Accept as single-box boundary or move ThingWorx DB / InfluxDB / External bridge off-host. |
| **8** | **Dual control-plane onboarding & S&F schema-change hazard** | `DeviceOnboardingService` must synchronize both Kepware and ThingWorx via REST (two control planes), and editing tags while Kepware S&F is actively buffering can invalidate buffered files. | Handle ThingWorx REST sync cleanly in onboarding and freeze tag schema edits during S&F outages. |

### Comparison with Other Evaluated Durability Options

See [durability-options/README.md](durability-options/README.md) for full details on Options A–C.

| Dimension | Option A: Dual Broker | Option B: DataLogger Backfill | Option C: Custom Edge Collector | **Target: ThingWorx + Mosquitto** |
|---|---|---|---|---|
| **Survives single broker down/crash** | Yes (other broker delivers) | Yes (SQL backfill later) | Yes (disk log at edge) | Yes (ThingWorx DB + `25s` overlap replay) |
| **Survives all brokers down** | No | Yes (DataLogger S&F) | Yes (disk log) | Yes (ThingWorx DB + Kepware S&F + backfill) |
| **New license / platform** | No | Yes (DataLogger plugin) | No | Yes (ThingWorx Platform + Interface) |
| **Custom edge daemon to maintain** | No | No | Yes (highest engineering risk) | No (vendor-native Kepware/ThingWorx) |
| **Independent SQL audit & backfill copy** | No | Yes | Only inside local log | Yes (`ThingWorx DB`, 7–30d retention) |
| **Single-host resource & ops weight** | Low–Medium | Medium | Low–Medium | High (most moving parts on 1 host) |

---

## 4. Step-by-Step Build Plan (Mapped to Estimate)

### Component 1 — Kepware
1. **Enable ThingWorx Native Interface + Store & Forward:**
   - Configure Kepware's ThingWorx Native Interface targeting ThingWorx Platform (AlwaysOn + AppKey).
   - Enable **Store & Forward** with local disk cache and **chronological replay**, sized for the longest expected ThingWorx outage.
2. **Windows service auto-restart:**
   - Configure Kepware Windows Service recovery to auto-restart on 1st/2nd/subsequent failures.

### Component 2 — ThingWorx
3. **Set up ThingWorx Server + ThingWorx DB:**
   - Provision ThingWorx Server backed by `ThingWorx DB (PostgreSQL)` (isolated from Spring's PostgreSQL), configure **AppKey** authentication, set **history retention to 7–30 days**, and enable **OS auto-restart**.
4. **Set up MQTT QoS 1 publisher with `lastPubTime` cursor:**
   - Publish `kepware/cycle` and `kepware/onchange` messages to Local Mosquitto at **QoS 1** in ThingWorx MQTT JSON format, persisting `lastPubTime` by **DB insertion timestamp (or monotonic `BIGSERIAL` sequence ID)**—never by raw sensor `event_time`—only after Mosquitto `PUBACK`, so late-arriving Kepware S&F rows are never skipped.
5. **Reconnect replay (`25s` overlap):**
   - On Mosquitto reconnect, query missed rows from `ThingWorx DB` starting at `lastPubTime - 25s` (by DB insertion cursor, covering `5 × autosave_interval` of the 5s Mosquitto crash window) and replay chronologically before resuming live traffic.

### Component 3 — Broker (Local Mosquitto)
6. **Configure Mosquitto persistence & auto-restart:**
   - Place persistence storage on **SSD** (`persistence true`, `autosave_interval 5` / `5s`, `max_queued_messages 400000`, `max_inflight_messages 20`, unset `persistent_client_expiration`).
   - Enable Windows Service **auto-restart** and configure Windows Firewall to keep local ports (`1883`, `8181`, `5432`, `57512`, `49320`) internal while allowing outbound TLS (`8883`) to External Mosquitto.

### Component 4 — Spring Boot
7. **Update `KepwarePayloadParser` (ThingWorx JSON + backward compatibility):**
   - Extend `KepwarePayloadParser` to parse ThingWorx MQTT JSON payloads while keeping full backward compatibility with the existing Kepware IoT Gateway narrow JSON format.
8. **Event-time ordering & startup hydration (`DeviceSnapshotCache` + `AlertEvaluationService`):**
   - Implement **newest-wins by tag timestamp (`"t"`)** in `DeviceSnapshotCache` so historical replays never overwrite newer live tag values.
   - **Hydrate `DeviceSnapshotCache` on startup** from each registered device's latest InfluxDB row so `telemetry.require-complete-snapshot: true` does not skip partial `ON_CHANGE` updates (`skippedIncomplete`) after a Spring restart.
   - Add an event-time ordering guard in `AlertEvaluationService` to **prevent replay flapping** on out-of-order or historical readings.
9. **Sync onboarding to ThingWorx (`DeviceOnboardingService`):**
   - Extend `DeviceOnboardingService` to also **create and bind onboarded devices in ThingWorx via ThingWorx REST API** alongside Kepware provisioning.
10. **Two-tier alert durability (disk spool -> PostgreSQL outbox/retry + InfluxDB alert `BatchWriter`):**
    - Write failed Postgres alerts to a local append-only disk spool (**`./dead-letter/alerts-outbox.jsonl`**) while PostgreSQL is unreachable, draining into the **PostgreSQL alert outbox/retry table** on recovery (idempotent via `uq_alert_events_rule_asset_time`), plus startup active-latch hydration.
    - Route `InfluxDbAlertStorageService` (`asset_alerts`) through a retryable **`BatchWriter` + `.lp` DLQ fallback** instead of single-shot `writePoint`.
11. **Raw MQTT DLQ & `.lp` DLQ inspect/replay:**
    - Persist unparseable MQTT payloads to **`./dead-letter/raw-mqtt.log`** before acking (never ack if disk write fails).
    - Add **`.lp` DLQ inspect/replay support** (service/endpoint to list, validate, and replay `./dead-letter/telemetry.lp` entries into InfluxDB 3).
12. **Scheduled gap detection + ThingWorx DB backfill:**
    - Add a scheduled **InfluxDB gap-detection job for `CYCLE` devices** (`LAG(time)` check) that automatically **backfills missing time windows from `ThingWorx DB`** (leveraging its 7–30d history retention).
13. **External Mosquitto `Pub`/`Sub` across firewall:**
    - Build a dedicated External Mosquitto TLS client with a **separate cursor/queue** so WAN/firewall drops never block local telemetry writes or InfluxDB batching.
14. **Health & monitoring metrics:**
    - Expose unified health and durability metrics covering **MQTT status** (local & external), **sync lag**, **`queuedMessages`**, **`deadLetteredWrites`**, **alert failures** (and outbox depth), and **detected/backfilled gaps**.

### Component 5 — QA
15. **Execute Pro/Con failure & recovery tests** (detailed in Section 5 below).

---

## 5. Data-Loss Prevention Test Suite (Proving Pros & Exposing Cons)

### Deterministic Test Harness

Do not rely on row counts alone (a duplicate can mask a missing tick). Configure Kepware Simulator devices with:
1. **Sequence device (`CYCLE`, 1s):** 10 tags including a strictly monotonic `RAMP` counter (`+1` per second) so any loss appears as `metric_01 - prev_val <> 1`.
2. **Alert device (`CYCLE`, 1s):** sawtooth/ramp tag crossing an alert threshold (`> 80`) and recovering (`< 50`) every 30s.
3. **Sparse device (`ON_CHANGE`):** 10 tags where only 1 tag changes every 10s.
4. **Load generator (scale tests):** 50–200 devices × 10 tags @ 1s (e.g., `Limit_Test`-style Simulator profiles).

Record automatically during every test:
- **Correctness:** missing counter ticks, time gaps, duplicate timestamps, missing/flapped `OPEN`/`RESOLVED` alerts in Postgres and InfluxDB, and `.lp` / raw DLQ counts.
- **Performance:** hop-by-hop latency & `sync lag` (`Kepware t` -> `ThingWorx DB` -> `Mosquitto` -> `Spring` -> `InfluxDB`), backlog drain time, and drain ratio (`outage_sec / catchup_sec`).
- **Cost (Windows Server):** CPU %, RAM GB per process, and SSD Write MB/s.

### Part A — Tests That Prove the PROS (`P1`–`P6`)

| ID | Pro Demonstrated | Fault / Scenario | Expected Result Proving the Pro |
|---|---|---|---|
| **P1** | **Survives long Local Mosquitto outages** | `net stop mosquitto` for **5 minutes**, then `net start mosquitto`. | ThingWorx saves `lastPubTime`, buffers ticks in `ThingWorx DB` (7–30d retention), and replays missed rows (`25s` overlap) at QoS 1 → **0 missing ticks**, **0 gaps**. |
| **P2** | **Vendor-native Disk Store & Forward** | Stop **ThingWorx Server** for **3 minutes** while Kepware polls; observe S&F disk cache growth; restart ThingWorx. | Kepware's native Disk Buffer holds timestamped readings on disk and replays chronologically on reconnect → **0 missing ticks** without custom edge daemon code. |
| **P3** | **Downstream & WAN fault isolation** | Run separate 2-minute outages: (a) kill Spring (`taskkill /F`), (b) stop InfluxDB 3, (c) **WAN cut** (block Firewall port `8883` to External Mosquitto). | (a) Mosquitto persistent session (`400000` queue) redelivers un-acked QoS 1 messages; (b) Spring `BatchWriter` blocks & applies back-pressure (`max_inflight_messages 20`); (c) WAN cut queues only in External Mosquitto's separate cursor/queue with zero impact on local writes → **0 missing ticks**. |
| **P4** | **Compound cascading outage + ThingWorx DB backfill** | Stop **Local Mosquitto + InfluxDB 3 simultaneously** for 2 minutes (and test gap backfill after an induced window); restore Mosquitto first, then InfluxDB 30s later. | Multi-hop buffers hand off cleanly (`ThingWorx DB` -> `Mosquitto` -> `Spring BatchWriter` -> `InfluxDB 3`), and the scheduled gap-detection job repairs any remaining `CYCLE` gap from `ThingWorx DB` → **0 missing ticks**, `gaps == 0`. |
| **P5** | **Poison-pill isolation + DLQ inspect/replay** | Inject 1 unparseable payload AND 1 4xx schema-conflicting payload amidst valid traffic. | Unparseable payload lands in `./dead-letter/raw-mqtt.log`; 4xx row lands in `./dead-letter/telemetry.lp`; healthy devices flow uninterrupted; `.lp` DLQ inspect/replay tooling lists and replays fixed rows cleanly. |
| **P6** | **Duplicate replay idempotency & audit trail** | Force a **duplicate replay** (reconnect overlap + manual backfill of the same window), then reconcile distinct `(device, t)` counts between `ThingWorx DB` and `InfluxDB 3`. | Exact 1:1 match (`COUNT(*) = COUNT(DISTINCT time)` per device), **0 duplicate rows**, **0 duplicate/flapped alerts** in `AlertEvaluationService` / Postgres. |

### Part B — Tests That Expose the CONS (`C1`–`C9`)

| ID | Con / Risk Exposed | Fault / Scenario | What This Test Reveals |
|---|---|---|---|
| **C1** | **Mosquitto 5s hard-crash blind spot (`taskkill /F`)** | Mid-stream, `taskkill /F /IM mosquitto.exe` right after Mosquitto PUBACKs ThingWorx; restart. Run **without** and **with** `25s` overlap replay. | **Without overlap:** exposes **1–5s of silent data loss** (RAM acked before `autosave_interval 5s` `.db` flush).<br>**With `25s` overlap:** closes loss to 0s, proving saved `lastPubTime` cursor + overlap replay + duplicate absorption are mandatory. |
| **C2** | **Mosquitto RAM queue overflow cliff (`400000`)** | Lower `max_queued_messages` in a test config (e.g., `300`) and stop InfluxDB until Spring back-pressures Mosquitto past the cap while ThingWorx publishes. | Exposes **silent broker drops**: Mosquitto drops overflow messages from RAM while still returning `PUBACK` to ThingWorx. Proves `$SYS` / `queuedMessages` monitoring and ThingWorx DB backfill are essential safety nets. |
| **C3** | **Out-of-order replay, delayed alerts & replay flapping** | Stop ThingWorx/Mosquitto for 2 minutes while the alert device breaches `> 80` and recovers to `40`; restore while live `40` readings arrive. | Exposes: (1) **alert latency** = outage + drain time, (2) **stale snapshot overwrite / alert flapping** if `DeviceSnapshotCache` or `AlertEvaluationService` lacks event-time guards, and (3) **sync lag** while draining backlog. |
| **C4** | **5-hop latency tax** | Measure steady-state p50 / p95 / p99 `ingested_at - kepware_t` and `sync lag` across all 5 hops. | Quantifies the latency overhead vs. direct `Kepware -> Mosquitto -> Spring` and shows cross-hop troubleshooting overhead. |
| **C5** | **Single-host resource cost & SSD write amplification** | Run 100–200 devices × 10 tags @ 1s on the single Windows Server, induce a 5-minute InfluxDB outage, and measure CPU, RAM, and SSD Write MB/s during recovery. | Exposes baseline RAM/CPU of running the full stack on one box, **3×–4× SSD write amplification** (`ThingWorx DB` 7–30d + Mosquitto `5s` `.db` + InfluxDB 3 + S&F), and drain contention. |
| **C6** | **PostgreSQL outage nuance on alert outbox/retry** | Stop Spring's **PostgreSQL** for 90s while alert thresholds cross (and test shared-instance blast radius if ThingWorx DB & Spring DB share one Postgres server). | Proves that a PostgreSQL-only outbox/retry table cannot accept new writes *while Postgres itself is down* unless paired with a local disk spool; also exposes shared-DB blast radius if not separated. |
| **C7** | **Cold-start `ON_CHANGE` skip on Spring restart** | Kill and restart Spring while the `ON_CHANGE` device changes only 1 of 10 tags. | Exposes that `require-complete-snapshot: true` drops partial `ON_CHANGE` updates (`skippedIncomplete`) until all tags change, unless startup cache hydration is built. |
| **C8** | **Dual control-plane drift & S&F schema-change hazard** | While ThingWorx is down (Kepware S&F actively buffering), modify device tags via `DeviceOnboardingService`, then restart ThingWorx. | Exposes two-system control-plane synchronization risk (Kepware + ThingWorx REST) and tests whether Kepware S&F stalls or invalidates buffered files on mid-outage tag edits. |
| **C9** | **Single Windows Server OS SPOF** | Simulate an unexpected OS crash or forced Windows Update reboot for 2 minutes. | Proves the physical boundary of single-host deployment: any outage of the OS itself loses un-flushed OS cache and the OS downtime window. |

### Verification Queries & Pass Criteria

Run after every fault test in Parts A and B:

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

- **Gap & Sequence Check:** `0` rows returned from the query above (`gaps == 0` in monitoring metrics).
- **Duplicate Replay Check:** `COUNT(*) = COUNT(DISTINCT time)` per device; zero duplicate alerts or flapping.
- **Alert Audit:** `expected_crossings` matches both PostgreSQL `alert_events` and InfluxDB `asset_alerts`; `alertFailures == 0` after recovery.
- **Dead-Letter Check:** `0` unexpected entries in `./dead-letter/telemetry.lp` and `./dead-letter/raw-mqtt.log` (except intentional `P5` poison-pill injection).

---

## 6. Executive Evaluation Scorecard & Open Decisions

### Test Scorecard Template

| Evaluation Dimension | Measured Result | Verdict |
|---|---|---|
| **Local Mosquitto clean stop (5 min)** | `___` lost ticks, `___`s drain time | **Pro** — ThingWorx DB (`7–30d`) + `lastPubTime` prevents loss |
| **Local Mosquitto killed (`taskkill /F`)** | `___`s lost (no overlap) / `___`s (with `25s` overlap) | **Con -> Mitigable** — exposes 5s `.db` window & replay complexity |
| **ThingWorx Server down (3 min)** | `___` lost ticks, `___` MB S&F disk used | **Pro** — native Kepware disk S&F works |
| **Spring killed / InfluxDB down / WAN cut** | `___` lost ticks, peak `queuedMessages = ___`, `syncLag = ___`s | **Pro** — persistent session + back-pressure + separate external queue hold |
| **Duplicate replay & ThingWorx DB backfill** | `___` duplicate rows, `___` backfilled windows | **Pro** — idempotent writes + event-time guards prevent corruption/flapping |
| **Mosquitto RAM queue overflow (`400000` cap)** | Drops begin at `___` msgs (`___` min outage) | **Con** — silent drop cliff if under-sized |
| **Steady-state latency (p50 / p99)** | `___` ms / `___` ms across 5 hops | **Con** — added latency & cross-hop debugging |
| **Alert resilience during Postgres outage** | `___` dropped/delayed alerts, `alertFailures = ___` | **Con -> Mitigable** — requires local spool + PG outbox/retry table |
| **Windows Server SSD & RAM footprint** | `___` GB RAM, `___`% CPU, `___` MB/s SSD write | **Con** — heavy single-host resource cost & 3×–4× write amplification |

### Remaining Open Decisions Before Starting Build

1. **PostgreSQL topology:** Confirm whether `ThingWorx DB` (7–30d retention) and Spring's PostgreSQL (alerts/assets/outbox) run as two isolated PostgreSQL instances or two databases on one server.
2. **External Mosquitto (`Pub` / `Sub`) scope:** Confirm which exact topics/payloads go outbound (`Pub`: alerts only, telemetry, or status) and inbound (`Sub`: OPC-UA writes, rules, or onboarding).
