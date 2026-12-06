# Option C: own edge collector with a local disk buffer

**Status: under evaluation.** Back to [overview](README.md).

## Idea

```
Kepware ─OPC UA subscription─▶ Edge collector (on the Kepware host)
                                  │ 1. append every value to a local on-disk log (fsync)
                                  │ 2. forward from the log; advance position only after the receiver acks
                                  ▼
                               Mosquitto / Spring / InfluxDB   (any outage downstream = log grows, then drains)
```

Replace the Kepware IoT Gateway MQTT agent with a small service you own, running on the same host as
Kepware. It subscribes to tag changes over OPC UA (the app already has a Milo OPC UA client), **writes every
value to local disk first**, then forwards from that log. Anything downstream (Mosquitto, network, Spring,
InfluxDB) can be down for as long as the disk lasts.

## Pros

| | |
|---|---|
| Durable at the source | The first copy outside Kepware is on disk, not in RAM, so even a broker crash loses nothing. |
| Covers every downstream outage | Mosquitto, network, Spring and InfluxDB all covered, sized by disk (cheap: GBs = days). |
| Full control | Your own timestamps, sequence numbers per device (exact gap detection), batching and retry; no dependence on IoT Gateway behaviour or bugs. |
| Exact loss detection | Sequence numbers make "no data lost" provable, not just likely. |
| No Kepware add-on license | Uses OPC UA, which Kepware already serves. |
| Broker becomes optional | The collector could write straight to Spring or InfluxDB; MQTT stays only if other consumers need it. |

## Cons

| # | Con | Impact | Mitigation |
|---|---|---|---|
| 1 | **You build and own critical infrastructure** | The collector *is* the single copy until forwarded; a bug in it loses data. Highest engineering and testing cost of the three. | Use a proven embedded log (e.g. Chronicle Queue, SQLite WAL, or a local NATS JetStream / Kafka) instead of a hand-written file format. |
| 2 | **New service on the Kepware host** | Deploy, upgrade, monitor and secure a second process on an OT machine; OT change control is often strict. | Run it as a Windows service with auto-restart; keep it small. |
| 3 | **OPC UA subscription limits** | Large tag counts need subscription and monitored-item tuning (sampling interval, queue size); misconfigured queues drop changes inside OPC UA. | Size queues; test at full tag count. |
| 4 | **Replaces existing onboarding flow** | Onboarding creates IoT Gateway MQTT agents today; it would have to configure the collector instead. | Collector reads its tag list from the same registry. |
| 5 | **Still one host** | Collector and Kepware share the host: disk failure or a host crash loses the un-forwarded log. | RAID or a mirrored disk; keep the forward lag small. |
| 6 | **Doesn't cover Kepware down** | Same limit as every option. | Device-side buffering. |
| 7 | **Duplicates on replay** | At-least-once forwarding sends duplicates after a crash. | Already handled downstream (idempotent writes), with event-time ordering. |

## Work involved

| Area | Change |
|---|---|
| New service | OPC UA subscriber, durable local log, forwarder with acked offsets, health endpoint; packaged as a Windows service. |
| Protocol | Message format with device, tag, value, quality, source timestamp and **sequence number**. |
| Spring | New ingest path (or keep MQTT with the collector as publisher); gap detection on sequence numbers. |
| Onboarding | Configure the collector's tag list instead of IoT Gateway agents. |
| Ops | Disk sizing, monitoring of log size and forward lag, upgrade procedure on the OT host. |
| Tests | Crash at every step (before or after append, during forward); full-load OPC UA test. |

## Open questions

- Is installing and operating a custom service on the Kepware host allowed (OT policy)?
- Tag count and change rate, which decide the OPC UA subscription design and disk sizing.
- Build on an embedded log library, or run a local broker with disk persistence (NATS JetStream, Kafka)?
