# Data durability: setup and failure plan

The app promises **no telemetry data loss**. This document covers what each component must be configured
to do, what happens when each one fails, and what is still open.

```
Kepware (publish, QoS 1) ──▶ Mosquitto (stores until acked) ──▶ Spring (acks only after InfluxDB stored it) ──▶ InfluxDB 3
```

Each hop hands data to the next and **keeps it until the next hop confirms it**. Data is lost only where a
hop lets go too early, or holds it only in RAM and crashes.

---

## 1. Kepware

- MQTT agents must publish with **QoS 1**. Agents created by onboarding already do
  (`DeviceOnboardingService`). If you create an agent manually or through `/api/iot-gateway/...`, set
  `qos: 1` yourself: a QoS 0 message is never queued for an offline subscriber.
- Run Kepware on the same host or LAN as Mosquitto to keep the Kepware → broker leg short.

## 2. Mosquitto (2.x)

`mosquitto.conf` (Windows: `C:\Program Files\mosquitto\mosquitto.conf`):

```conf
listener 1883
# keep your existing auth (allow_anonymous / password_file)

# Keep sessions and queued messages across broker restarts
persistence true
persistence_location C:\ProgramData\mosquitto\        # Linux: /var/lib/mosquitto/  (writable by the service)
autosave_interval 10                                  # default 1800 s = up to 30 min lost on a broker crash

# How much is held while Spring or InfluxDB is down (per client)
max_queued_messages 400000                           # default 1000 ≈ only ~10 s at 100 msg/s
max_queued_bytes 0                                   # no byte cap; RAM is the real limit

# Must be >= influxdb.batch.max-messages (20)
max_inflight_messages 20

# Leave persistent_client_expiration UNSET: the Spring session must never expire.
```

| Setting | Default | Why change it |
|---|---|---|
| `persistence` | false | Without it, everything waiting for Spring is lost when the broker restarts |
| `autosave_interval` | 1800 s | The queue is saved to disk only this often; a crash loses up to this long |
| `max_queued_messages` | 1000 | **The real outage limit.** Beyond it Mosquitto silently drops |
| `max_inflight_messages` | 20 | If lower than `max-messages`, throughput collapses to in-flight / flush-interval |
| `persistent_client_expiration` | never | If set, a long outage deletes Spring's session and its queue |

**Sizing:**

```
max_queued_messages = messages/sec × longest outage to survive (s)
RAM                 ≈ max_queued_messages × payload size
```

| Outage | at 100 msg/s | RAM at ~1 KB/msg |
|---|---|---|
| 10 min | 60 000 | ~60 MB |
| 1 h | 360 000 | ~360 MB |
| 24 h | 8.6 M | ~8.6 GB (too much for Mosquitto; use a disk-backed broker) |

Mosquitto keeps the queue **in RAM**; the persistence file is a periodic snapshot. Measure your real
payload size: one message carrying 50 devices × 10 tags is far more than 1 KB.

**Run it as a service that restarts itself.** On Windows: Services → Mosquitto Broker → Recovery → "Restart
the Service" for the first, second and subsequent failures, reset after 1 day. On Linux: `Restart=always` in
systemd.

## 3. Spring app (already implemented)

| Mechanism | Where |
|---|---|
| Persistent session (`cleanSession=false`, fixed `mqtt.client-id`) | `MqttSubscriberService` |
| Manual acks: PUBACK only after InfluxDB stored the rows | `MqttSubscriberService` → `TelemetryProcessingService` → `InfluxDbTelemetryService` → `BatchWriter` |
| Retry with backoff (0.5 s → 30 s), in order, forever | `BatchWriter.flushWithRetry` |
| Full queue → wait (back-pressure), never drop | `BatchWriter.add` |
| Invalid rows (HTTP 4xx data errors) → `./dead-letter/telemetry.lp`, then ack | `InfluxDbTelemetryService.deadLetter` |
| Shutdown: one last attempt, the rest stays un-acked → redelivered | `BatchWriter.close` |

Config (`application.yml`): `influxdb.batch.max-messages` must be ≤ Mosquitto `max_inflight_messages`.
Never change `mqtt.client-id` between deployments: a new id means a new, empty session, and the old
queue is orphaned.

---

## 4. Failure matrix

| What fails | What happens | Loss? |
|---|---|---|
| **Spring stops / restarts / crashes** | Broker keeps queuing for the session; un-acked messages are redelivered on reconnect | **None**, up to `max_queued_messages` |
| **InfluxDB down** (Spring up) | Batch retried; queue fills; MQTT intake waits; broker queues the rest | **None**, up to `max_queued_messages` |
| **InfluxDB rejects data** (type conflict) | Rows go to the dead-letter file, then acked | None (needs a manual replay) |
| **Mosquitto restarts cleanly** | Persisted sessions and queues are restored | None |
| **Mosquitto crashes** (kill, power) | Messages received since the last autosave are lost | **Up to `autosave_interval` (10 s)** |
| **Mosquitto down** | Kepware cannot publish. Whether Kepware buffers is **not verified** | **Possibly the whole outage** |
| **Broker queue full** (outage longer than sized) | Mosquitto drops new messages for Spring | **Yes**: size the queue and alert on it |
| **Postgres down when an alert fires** | Alert logged and dropped; never re-fires | **Yes**: open gap, see plan |
| **Malformed MQTT payload / processing bug** | Logged and acked | Payload lost (unusable anyway, but no trace kept) |

**The weakest link is Mosquitto itself.** It's one process holding the only copy of un-delivered data,
and nothing upstream re-sends what it lost.

---

## 5. Plan to keep the promise

### Now: configuration only, no code
1. Apply the `mosquitto.conf` above, sized to your real message rate and payload size.
2. Set Mosquitto (and the Spring app) to restart automatically as services.
3. **Verify Kepware's behaviour while the broker is down**: stop Mosquitto for 60 s and check whether that
   minute shows up in InfluxDB after the restart. If it doesn't, that's the outage window you must keep
   small (step 2 plus monitoring).
4. Run the acceptance test in section 6.

### Next: code changes in this repo
5. **Alert outbox.** Retry alert writes to Postgres instead of dropping them (closes the alert gap).
6. **Raw dead-letter.** Save the raw MQTT payload to `./dead-letter/raw-mqtt.log` when parsing or
   processing fails, so nothing disappears without a trace.
7. **Loss detection.** You can't promise "no loss" without being able to prove it:
   - expose `/actuator/health` + metrics (`queuedMessages`, `deadLetteredWrites`, `failedWrites`, MQTT connected);
   - a scheduled **gap check**: for each CYCLE device, find missing intervals in InfluxDB (expected
     every `publish-rate-ms`) and log or alert them.
8. Alert on Mosquitto's own stats (`$SYS/broker/clients/connected`, `$SYS/broker/store/messages/count`,
   `$SYS/broker/messages/dropped` if your version publishes it).

### Later: only if the Mosquitto single point of failure is not acceptable
Kepware has no durable buffer, so Mosquitto being down means lost data. Options under evaluation,
each with pros and cons: [durability-options/](durability-options/README.md).

9. Replace Mosquitto with a clustered, disk-backed broker (EMQX or HiveMQ cluster, or Kafka behind an MQTT
   bridge), **or** confirm and enable a Kepware-side buffer. Mosquitto has no clustering, so one Mosquitto
   can never be fully loss-free against a crash.

---

## 6. Acceptance test (run after any change to this chain)

With Kepware publishing, test each failure for 60 s, then check InfluxDB for gaps, and check that `/status`
`deadLetteredWrites` didn't change:

| # | Stop | Expect |
|---|---|---|
| 1 | Spring app | No gap after it restarts (proves persistent session + manual acks) |
| 2 | InfluxDB | `queuedMessages` rises (≤ 1000), MQTT pauses, no gap after restart |
| 3 | Mosquitto (clean `net stop` / `systemctl stop`) | No gap after restart, unless Kepware doesn't buffer: record the result in section 4 |
| 4 | Mosquitto (kill the process) | Gap ≤ `autosave_interval` |

Gap check query (CYCLE at 1 s; adjust to your publish rate):

```sql
SELECT device, time, prev_time, time - prev_time AS gap
FROM (
  SELECT device, time, LAG(time) OVER (PARTITION BY device ORDER BY time) AS prev_time
  FROM device_telemetry
  WHERE publish_mode = 'CYCLE' AND time >= now() - INTERVAL '15 minutes'
) t
WHERE time - prev_time > INTERVAL '3 seconds'
ORDER BY gap DESC;
```
