# Option B: DataLogger second copy and backfill

**Status: under evaluation.** Back to [overview](README.md).

## Idea

```
           ┌─ IoT Gateway (MQTT) ─▶ Mosquitto ─▶ Spring ─▶ InfluxDB     (live path, as today)
Kepware ───┤                                                ▲
           └─ DataLogger plugin ─▶ SQL database ─────▶ Backfill service (fills gaps)
              (store-and-forward to local disk while SQL is unreachable)
```

Kepware's **DataLogger** plugin writes the same tag values to a SQL database (for example the existing
Postgres) through a path that doesn't use MQTT. DataLogger has **store-and-forward**: while the database is
unreachable, it buffers to disk on the Kepware host and forwards later. A backfill service in Spring runs gap
detection on InfluxDB and fills any missing intervals from the DataLogger tables.

## Pros

| | |
|---|---|
| Fully independent second path | Doesn't depend on MQTT at all, so it covers Mosquitto down, **both** brokers down, Spring down and InfluxDB down. |
| Disk-backed at the source | Store-and-forward buffers on the Kepware host's disk, unlike the IoT Gateway's in-memory buffer. |
| A real "return point" | Any gap found later (even days later) can be repaired as long as the SQL copy is kept. |
| Live path untouched | MQTT pipeline stays as is; backfill is a separate, slower process. |
| Audit value | The SQL copy is an independent record to reconcile against: proof of no loss. |

## Cons

| # | Con | Impact | Mitigation |
|---|---|---|---|
| 1 | **Paid plugin** | DataLogger is a licensed Kepware add-on. | Check existing license or budget. |
| 2 | **Known store-and-forward issues** | PTC lists cases where logging stops with store-and-forward enabled, or the file doesn't drain after reconnect, in some versions. | Pin a Kepware version where it's fixed; monitor DataLogger events. |
| 3 | **Store-and-forward file limits** | Files have a maximum size; changing the log item list can make a stored file unusable. | Size files for the longest outage; never change log items during an outage. |
| 4 | **Two data models** | DataLogger's table layout (narrow or wide, per its config) differs from `device_telemetry`, so the backfill must map between them. | One mapping, covered by tests. |
| 5 | **Second configuration to maintain** | Every onboarded device must also be added to DataLogger log groups; drift means gaps that can't be backfilled. | Onboarding also manages DataLogger groups, if the Config API exposes them (to verify). |
| 6 | **Double load on Kepware and the database** | Every value is also written to SQL; storage grows. | Retention policy on the DataLogger tables (e.g. keep 7–30 days). |
| 7 | **Backfill isn't live** | Alerts don't fire for backfilled data unless explicitly re-evaluated, and dashboards show the gap until it's filled. | Decide whether backfilled data re-runs alert rules (time-ordered). |
| 8 | **Doesn't cover Kepware down** | Same limit as every option. | Device-side buffering. |

## Work involved

| Area | Change |
|---|---|
| Verification (first) | Confirm license, Kepware version, and that store-and-forward works reliably on that version; check whether the Config API can manage DataLogger groups. |
| Kepware | Configure DataLogger: DSN to SQL, log groups for monitored tags, store-and-forward on, file size limits. |
| Gap detection | Scheduled job: missing intervals per device in InfluxDB (needed anyway). |
| Backfill service | For each gap, read DataLogger rows, map to `device_telemetry` rows, write through the existing idempotent writer. |
| Onboarding | Keep DataLogger log groups in sync with onboarded devices. |
| Docs and tests | Mapping tests, gap → backfill test, retention notes. |

## Open questions

- Is a DataLogger license available, and which Kepware version runs in production?
- Can DataLogger log groups be managed through the Kepware Config API (automation), or only by hand?
- Should backfilled data trigger alerts?

## Sources

- [PTC CS321757: DataLogger store and forward](https://www.ptc.com/en/support/article/CS321757)
- [PTC CS321247: logging stops with store and forward enabled](https://www.ptc.com/en/support/article/CS321247)
- [PTC CS364036: store and forward not functioning properly](https://www.ptc.com/en/support/article/CS364036)
