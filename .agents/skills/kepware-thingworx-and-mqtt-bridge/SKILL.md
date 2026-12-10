---
name: kepware-thingworx-and-mqtt-bridge
description: >-
  Reference guide for the Kepware ThingWorx Native Interface (Disk Store & Forward + Windows
  service auto-restart), ThingWorx Server + PostgreSQL (AppKey, 7-30d retention, OS auto-restart,
  lastPubTime cursor, 25s overlap replay), Local Mosquitto persistence (autosave_interval 5s,
  max_queued_messages 400000, max_inflight_messages 20, SSD, auto-restart), DeviceOnboardingService
  ThingWorx REST sync, and External Mosquitto TLS Pub/Sub bridge with separate cursor/queue. Use
  whenever configuring or building the ThingWorx relay, Local/External MQTT bridges, or ThingWorx onboarding.
---

# ThingWorx Relay, Local Mosquitto & External MQTT Bridge

Use this reference when working on the Kepware ThingWorx interface, ThingWorx ingestion/replay relay, Local Mosquitto durability settings, ThingWorx-backed onboarding, or the firewall-spanning External Mosquitto bridge.

## 1. Target Data Flow

```text
PLCs <-> Kepware (ThingWorx Interface + Win Auto-Restart) -> Disk S&F (chronological)
  -> ThingWorx Server (AppKey + OS Auto-Restart) <-> ThingWorx DB (PostgreSQL, 7-30d retention)
  -> Local Mosquitto (QoS 1, SSD .db, autosave 5s, 400k queue, inflight 20, auto-restart)
  -> Spring Boot (manual ack, ThingWorx+Kepware parser, gap backfill from ThingWorx DB)
  <-> Firewall <-> External Mosquitto (TLS Pub / Sub, separate cursor/queue)
```

- **Separate databases:** Isolate `ThingWorx DB (PostgreSQL)` from Spring's PostgreSQL (Alerts & Assets) so maintenance, locks, or an outage on one does not bring down the other.
- **Kepware control plane stays local:** Spring Boot continues managing Kepware via Configuration API REST (`https://127.0.0.1:57512/config/v1`) and OPC-UA (`opc.tcp://127.0.0.1:49320`).

## 2. Kepware ThingWorx Interface & Store & Forward

- Enable Kepware's **ThingWorx Native Interface** with **Store & Forward** (`disk cache`, **chronological replay**), sized for the longest expected ThingWorx outage.
- Configure Kepware as a Windows Service with **auto-restart** on failure.
- **S&F schema-change hazard:** Avoid modifying tag definitions or monitored items on a device while Kepware's Store & Forward buffer holds un-forwarded outage data.

## 3. ThingWorx Server, AppKey, Cursor & `25s` Overlap Replay

1. **Platform & Retention:** Provision ThingWorx Server + `ThingWorx DB (PostgreSQL)`, configure **AppKey** auth, **7–30 day history retention**, and **OS auto-restart**. ThingWorx must persist incoming Kepware data to `ThingWorx DB` before confirming receipt.
2. **QoS 1 Publisher (`kepware/cycle`, `kepware/onchange`):** Publish to Local Mosquitto with QoS 1 and persist a **`lastPubTime` cursor tracked by DB insertion timestamp (or monotonic `BIGSERIAL` sequence ID)**—never by raw sensor `event_time`—only after Mosquitto returns `PUBACK`. Using DB insert time/ID guarantees live ticks cannot advance the cursor past late-arriving Kepware Store & Forward rows from an earlier outage.
3. **`25s` Reconnect Overlap Replay:** Mosquitto acks into RAM before its 5s `.db` autosave, creating a ≤5s crash-loss window. On Mosquitto reconnect, query missed rows from `ThingWorx DB` starting at **`lastPubTime - 25s`** (by the DB insertion cursor, `25s` overlap) and replay chronologically before resuming live publish; downstream InfluxDB 3 and Postgres (`uq_alert_events_rule_asset_time`) absorb duplicates idempotently.
4. **Payload Contract & Backwards Compatibility:** Update `KepwarePayloadParser` in Spring to parse ThingWorx MQTT JSON format while **keeping backward compatibility** with the existing Kepware IoT Gateway narrow JSON format (`{"timestamp": ..., "values": [{"id": "Channel.Device.Group.Tag", "v": ..., "q": true, "t": ...}]}`).
5. **Backfill Source:** `ThingWorx DB`'s 7–30 day retention also serves Spring's scheduled InfluxDB gap-detection job to backfill missing `CYCLE` time windows.

## 4. Local Mosquitto Requirements

- `persistence true`, `.db` persistence file placed on **SSD** (in the user's configured host location), and **`autosave_interval 5`** (`5s`).
- **`max_queued_messages 400000`** (warning: Mosquitto queues in RAM and silently drops overflow past `400000` while still sending `PUBACK` to ThingWorx).
- **`max_inflight_messages 20`** (`>= influxdb.batch.max-messages`) and leave `persistent_client_expiration` unset so Spring's persistent session never expires.
- Configure Windows Service **auto-restart** and monitor `$SYS/broker/store/messages/count` and `$SYS/broker/messages/dropped`.

## 5. Spring Onboarding & External Mosquitto Bridge

- **Onboarding (`DeviceOnboardingService`):** Support creating and binding onboarded devices in **ThingWorx via ThingWorx REST API** alongside Kepware provisioning so both control planes stay synchronized.
- **External Mosquitto (`Pub`/`Sub` across firewall):**
  - Separate Paho TLS client (`mqtt.external.*`, port `8883`) with a **separate cursor and queue** so WAN/firewall cuts never block local telemetry writes or InfluxDB batching.
  - Persist outbound `Pub` messages to a durable outbox (advancing cursor/removing only on `deliveryComplete` `PUBACK`).
  - Use `setManualAcks(true)` for inbound `Sub` commands (e.g., remote OPC-UA writes), enforcing idempotency (`commandId`) and audit persistence before acking.

## 6. High-Security Host Rule (Mandatory)

- **Workspace-only freedom:** You may create and edit project files inside this repository without asking.
- **External host paths & security:** This machine has strict security rules. Always follow the user's existing storage locations for Mosquitto (`.conf`/`.db`), ThingWorx, PostgreSQL, InfluxDB 3, and Kepware S&F. **Never silently create, read, probe, or modify** files, folders, configs, Windows Services, or Windows Firewall rules outside the current project folder—**ask the user first** with the exact proposed path or action and wait for explicit approval.

## 7. Canonical References

- Architecture & test plan: [docs/thingworx-architecture-showcase.md](../../../docs/thingworx-architecture-showcase.md)
- Durability baseline: [docs/data-durability.md](../../../docs/data-durability.md), [docs/durability-options/README.md](../../../docs/durability-options/README.md)
- Code: `src/main/java/com/fpt/kepware/service/MqttSubscriberService.java`, `KepwarePayloadParser.java`, `onboarding/DeviceOnboardingService.java`
