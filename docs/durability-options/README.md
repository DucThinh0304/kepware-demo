# Closing the Mosquitto single point of failure: options

**Status: under evaluation, nothing decided or implemented.**

## The problem

```
Kepware (no durable buffer) ──▶ Mosquitto (single process) ──▶ Spring ──▶ InfluxDB
```

Everything after Mosquitto is protected (persistent session, manual acks, retry, back-pressure; see
[../data-durability.md](../data-durability.md)). Mosquitto itself is not:

- **Mosquitto down:** Kepware's IoT Gateway agent has only a small in-memory buffer. When it fills, Kepware
  logs *"published events buffer is full. Dropping new data change events"*, and it doesn't survive a
  Kepware restart. Kepware reads only the device's current value, so missed readings can't be fetched later.
- **Mosquitto crash:** messages received since the last `autosave_interval` are lost.

## The options

| | Option | Idea | Covers one broker down | Covers all brokers down | New license | Effort |
|---|---|---|---|---|---|---|
| A | [Dual broker](option-a-dual-broker.md) | Kepware publishes to 2 brokers; Spring removes duplicates | ✅ | ❌ | No | Medium |
| B | [DataLogger backfill](option-b-datalogger-backfill.md) | Second, independent copy in SQL; fill gaps from it | ✅ (gaps filled later) | ✅ | Yes (DataLogger plugin) | Medium |
| C | [Edge collector](option-c-edge-collector.md) | Own service on the Kepware host writes to local disk first, then forwards | ✅ | ✅ | No | High |

They can be combined: **A + gap detection** first, and **B** later as the backfill safety net.

## What no option covers

If **Kepware itself** (or its host) is down, values are never read, and nothing downstream can recover them.
Only device-side buffering (PLC history) covers that. The realistic promise is:

> **No loss of any value Kepware has read.**

## Needed for any option

- **Gap detection.** A scheduled check for missing intervals per device (query in
  [../data-durability.md](../data-durability.md#6-acceptance-test-run-after-any-change-to-this-chain)).
  Without it, a loss can't be noticed, so "no data loss" can't be proven.
- **Event-time ordering.** Use the tag's own timestamp (`"t"`) rather than arrival order for row timestamps,
  the snapshot cache and alert evaluation. A and B need it, and it also makes redelivery after a Spring
  restart safer.

## Sources

- [PTC IoT Gateway help: event messages](https://www.ptc.com/en/support/help/-/media/86FE5F479F7C49AA9CE348E8D6F08721.ashx)
- [PTC Community: IoT agents not reconnecting after a broker outage](https://community.ptc.com/kepware-396/kepware-server-ex-iot-agent-reconnection-issue-146724)
- [PTC CS321757: DataLogger store and forward](https://www.ptc.com/en/support/article/CS321757)
