# Option A: dual broker (active-active)

**Status: under evaluation.** Back to [overview](README.md).

## Idea

```
           ┌─ MQTT agent A ─▶ Mosquitto A (host 1) ─┐
Kepware ───┤                                        ├─▶ Spring (subscribes to both) ─▶ InfluxDB
           └─ MQTT agent B ─▶ Mosquitto B (host 2) ─┘
```

Kepware publishes the same data through two IoT Gateway agents to two independent brokers. Spring subscribes
to both, each with its own persistent session and manual acks, and removes duplicates downstream. Data is lost
only if **both** brokers are down at the same time.

## Pros

| | |
|---|---|
| No single broker failure point | Either broker can crash, restart, be patched or run out of disk; the other path keeps delivering. Removes the `autosave_interval` crash window. |
| Covers Kepware agent bugs | If one agent gets stuck and never reconnects (a reported Kepware issue), the other agent still delivers. |
| Zero-downtime broker maintenance | Restart or upgrade one broker at a time. |
| Reuses existing safety | InfluxDB writes are idempotent (same table + tags + timestamp = overwrite); alerts are deduplicated by `uq_alert_events_rule_asset_time`; manual acks and retry already exist. |
| No new license or datastore | Mosquitto and IoT Gateway agents only. |
| Moderate Spring change | Mostly `MqttSubscriberService` and `DeviceSnapshotCache`. |

## Cons

| # | Con | Impact | Mitigation |
|---|---|---|---|
| 1 | **Duplicates don't line up automatically** | Row timestamp today is the agent's publish time (`batchTimestampMs`). A and B publish ms apart, so the same reading becomes **two rows**, and data doubles silently. | Use the tag timestamp (`"t"`) as the row timestamp. **Must be verified:** identical `"t"` from both agents for the same reading. |
| 2 | **Older data overwrites newer data in the cache** | A recovering broker replays its backlog; old values merge into `DeviceSnapshotCache` after newer values from the other path. | The cache accepts a reading only if its tag timestamp is newer than the cached one (newest wins). |
| 3 | **Alerts out of order** | Replayed backlog makes rules see old breaches after newer normal values: false triggers and flapping. | Per device, skip evaluation for data older than the last evaluated timestamp. |
| 4 | **Double load** | Kepware publishes twice, two brokers run, Spring parses and evaluates twice, InfluxDB ingests every row twice (deduplicated at compaction). | Size for 2×; measure beyond ~1000 devices. |
| 5 | **Shared failure points** | Both brokers on one host, power feed or switch fail together. | Separate hosts and network paths. |
| 6 | **Silent single-path running** | If one path dies quietly, you're back to one broker without knowing it. | Per-broker health on `/status`; alert when one path stops delivering. |
| 7 | **Agent drift** | Editing agent A's item list but not B's makes the streams differ. | Onboarding creates and deletes agents in pairs; document "never edit only one". |
| 8 | **Doesn't cover both brokers down, or Kepware down** | Residual risk. | Gap detection; Option B as a backfill net. |

## Work involved

| Area | Change |
|---|---|
| Verification (first) | Capture the same readings from two agents; confirm the per-tag `"t"` values are identical. If not, deduplication needs another key and this option must be redesigned. |
| Event-time ordering | Row timestamp from tag timestamps; newest-wins cache; alert ordering guard. Useful even without a second broker. |
| `MqttSubscriberService` | List of brokers; one client and persistent session each; acks routed to the client that received the message. |
| Onboarding | Create and delete IoT Gateway agent pairs (A and B). |
| Config | `mqtt.brokers: [...]`, `onboarding.kepware-mqtt-broker-urls: [...]`. |
| Ops | Second Mosquitto with identical config on a separate host; monitoring per broker. |
| Docs and tests | Update `data-durability.md`, `AGENTS.md`; tests for duplicates, replay ordering and one-path failure. |

## Open questions

- Are per-tag `"t"` timestamps identical across two agents publishing the same tag? (Decides feasibility.)
- Does the IoT Gateway license or performance allow doubling the agents and items?
- Where does broker B run (separate host available)?
