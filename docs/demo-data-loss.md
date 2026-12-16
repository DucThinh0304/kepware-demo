# Demo: No Data Lost (4 assets, ~25 min)

> Goes with [datalogger-architecture-v7.md](datalogger-architecture-v7.md).
> One goal: **show that every reading survives when any one part is stopped.**

---

## 1. The idea in one picture

```
                    ┌─ IoT Gateway ─> Mosquitto ─> Spring (MQTT inbox) ─┐
Kepware Simulator ──┤                                                   ├─> PostgreSQL landing ─> Spring ingestor ─> InfluxDB
                    └─ DataLogger (Store & Forward on disk) ────────────┘                              └─> external Mosquitto
```

Each asset has a counter tag `seq` that goes up by 1 every second. It is the reading's id.
Every reading travels **two independent paths**. If one path breaks, the other still delivers it, and
Spring stores each reading once. If `seq` 51…100 are all in InfluxDB after an outage, nothing was lost.

**Where readings wait while something is down:**

| Stopped | MQTT path | DataLogger path |
|---|---|---|
| Mosquitto | Stops (lost on this path) | **Keeps going** → fills the gap |
| Spring | Waits in the broker queue | Waits in the landing table |
| PostgreSQL | Waits in the broker (Spring doesn't ack) | **Waits in the Store & Forward file on disk** |
| InfluxDB | Waits in the landing table | Waits in the landing table |

---

## 2. Setup (Kepware Simulator)

**Script (Spring running, Kepware runtime started):** creates everything below except the DataLogger log
group, with the timestamp settings, plus the alert rule `Overheat` (temperature > 80) per asset. Safe to
run again.

```powershell
.\infra\demo\setup-demo-assets.ps1
```

What it sets up:

- 4 Simulator devices, channel = device = `DEMO01`–`DEMO04`, tag group `Monitored`, scan rate 500 ms:
  - `seq` = `RAMP(1000, 0, 2147483647, 1)` (Long): +1 per second.
  - `temperature` = `SINE(1000, 20, 90, 0.05, 0)`: crosses 80 now and then.
  - `pressure` = any Simulator value.
- IoT Gateway MQTT agent → `127.0.0.1:1883`, QoS 1, publish every 1 s, per-value timestamps on.
- Both paths must give a reading the **same timestamp**, or the duplicate check sees two readings
  (checked on the dev machine: 100% exact match with these settings):
  - every demo device: Scan Mode = "Request All Data at Scan Rate", 500 ms;
  - every IoT item: **"Send every scan" off** (send on change only; with it on, unchanged values are resent
    with a new read time);
  - DataLogger log group: timestamps in **UTC** ("use local time" off); `_VALUE` → `str_value`,
    `_NUMERICID` → `dl_numeric_id` (needs `infra/postgres/003`), `num_value` unmapped. Kepware applies
    mapping changes only while the log group is disabled.
- DataLogger: narrow format, log on data change, Store & Forward on, target `telemetry_landing`.
- One alert rule: `temperature > 80`.
- External Mosquitto on `127.0.0.1:1884` (optional scenario 5), with a subscriber window:
  `mosquitto_sub -p 1884 -t "kepware/external/#" -v`.
- Open side by side: **watcher** (main screen), **Spring log**, **Windows Services** (to stop/start parts).

---

## 3. The watcher (demo only)

`infra/demo/demo-watch.ps1`: a PowerShell script, not a service. It runs outside Spring, so it keeps
reporting when Spring is down. Every 2 s it checks each part and prints a line when something changes.

```powershell
.\infra\demo\demo-watch.ps1 -StoreForwardDir "<Kepware Store & Forward folder>" -Psql "psql" -Assets DEMO01,DEMO02,DEMO03,DEMO04
```

- Database and InfluxDB settings come from the same environment variables Spring uses
  (`DB_URL`, `DB_USERNAME`, `DB_PASSWORD`, `INFLUXDB3_HOST`, `INFLUXDB3_TOKEN`, `INFLUXDB3_DATABASE`).
- `-StoreForwardDir`: only the folder size is read. Wrong or empty path → `S&F ?`, keeps running.
- `-InfluxTable`: `device_telemetry_v2` until the switch (phase 3), then `device_telemetry`.

What it prints (v7 adds the per-path columns and the external broker):

```
10:02:10  MQTT UP  SPRING UP  PG UP  INFLUX UP  EXT UP  S&F 0 KB  pending 0
          seq     mqtt  datalogger  influx  external
          DEMO01    50          50      50        50
10:02:12  !!! MOSQUITTO DOWN  at seq DEMO01=50 DEMO02=50 ...
10:02:40  ... mqtt 50  datalogger 78  influx 76  external 76
10:03:02  +++ MOSQUITTO UP    window = 51..100
10:03:05  ✔  RECOVERED DEMO01 51..100: influx 50/50 (from MQTT 0, DATALOGGER 50)  external 50/50
```

On DOWN it beeps and remembers each asset's last stored `seq`. On UP it waits until nothing is pending,
then counts the window in InfluxDB, shows which path supplied it, and prints `✔ RECOVERED` or
`✘ MISSING DEMO02 seq 73,74` in red. Everything is also written to `./demo-logs/watch-<date>.log`.

### 3.1 Reading the Spring log

The Spring log is the second screen of the demo. It is **quiet while healthy** and **loud on outages
and recovery**.

Save it to a file and show only the demo lines:

```powershell
New-Item -ItemType Directory -Force demo-logs | Out-Null; .\mvnw.cmd spring-boot:run *>&1 | Tee-Object demo-logs\spring.log
```

```powershell
Get-Content demo-logs\spring.log -Wait | Select-String "PATH_STATE_CHANGE|PIPELINE_STATUS|SEQ_|INGEST_|MQTT_INBOX|DEDUP_|ALERT_|GAP_|UNKNOWN_ITEM"
```

**Healthy** (every 10 s, nothing else):

```
PIPELINE_STATUS live=HEALTHY landing=HEALTHY ingest=HEALTHY pending=200 landing_lag_s=0
SEQ_TRACK backlog=200 DEMO01.DEMO01 live=120 influx=119 | DEMO02.DEMO02 live=120 influx=119 | ...
```

- `live` is the MQTT path (the live view); `landing` is rows arriving in `telemetry_landing`;
  `ingest` is the step into InfluxDB.
- `pending` around 200 is normal: the last 2 s of readings from both paths, held by the reorder window.
  A backlog means this number keeps growing.
- `SEQ_TRACK`: `live` is the newest `seq` seen on MQTT, `influx` the newest stored. One or two apart is
  normal.

**What each kind of line means:**

| Line | Meaning | When |
|---|---|---|
| `PATH_STATE_CHANGE path=… from=… to=… reason=…` | A part went down or came back | Start and end of every scenario |
| `MQTT_INBOX status=NOT_ACKED … attempt=n backoff_ms=…` | Spring can't store an MQTT message, so it holds it un-acked (the broker keeps it) | PostgreSQL down |
| `MQTT_INBOX status=RECOVERED` | The held message is stored and acked; the broker queue drains | PostgreSQL back |
| `INGEST_RETRY reason=INFLUX_DOWN\|POSTGRES_DOWN attempt=n backoff_ms=…` | Ingest rolled back; nothing marked done; retries 0.5 s → 30 s | InfluxDB or PostgreSQL down |
| `INGEST_BATCH rows=… late=…` | A big batch (a drain); shown only for drains, steady batches are DEBUG | Recovery |
| `INGEST_LATE_DATA <device> rows=… oldest=…` | Readings older than 60 s stored now, with their original time | Recovery |
| `SEQ_CONTINUITY <device> range=51..100 missing=0` | **The proof line**: the drained window has no holes | End of a drain |
| `ALERT_OPENED … late=true` | An alert from data that arrived late (marked, not dropped) | After an outage |
| `UNKNOWN_ITEM device=… rows=…` | Readings of a device that isn't onboarded; kept in the dead-letter file | Misconfiguration |
| `GAP_UNRECOVERABLE`, `SEQ_RESET` | Kepware itself stopped: a real, recorded gap | S6 |

**Per scenario (what to point at):**

| Scenario | While down | After it comes back |
|---|---|---|
| S1 Mosquitto | `PATH_STATE_CHANGE path=LIVE to=DOWN reason=MQTT_CONNECTION_LOST`; `SEQ_TRACK` shows `live` frozen while `influx` keeps counting (DataLogger fills in) | `path=LIVE to=HEALTHY reason=MQTT_CONNECTED`; `live` jumps forward |
| S2 Spring | (no Spring log; the watcher shows it) | Startup: `INGEST_BATCH rows=<backlog> late=…`, `INGEST_LATE_DATA`, `SEQ_CONTINUITY … missing=0` |
| S3 PostgreSQL | `MQTT_INBOX status=NOT_ACKED`, `INGEST_RETRY reason=POSTGRES_DOWN`, `PIPELINE_STATUS … pending=?` | `MQTT_INBOX status=RECOVERED`, `INGEST_BATCH`, `path=INGEST to=HEALTHY reason=DRAIN_COMPLETE`, `SEQ_CONTINUITY … missing=0`; then `INGEST_LATE_DATA` while Store & Forward empties |
| S4 InfluxDB | `INGEST_RETRY reason=INFLUX_DOWN attempt=n`, `path=INGEST to=DOWN`; `SEQ_TRACK backlog` grows | `INGEST_BATCH`, `DRAIN_COMPLETE`, `SEQ_CONTINUITY … missing=0` |

**Duplicate lines:** every reading arrives twice, so `DEDUP_SKIPPED source=<path> device=… rows=…` is
DEBUG in steady state and INFO during a drain (S2/S3: the second path's copies being skipped).
`DEDUP_VALUE_MISMATCH` (WARN) means the two paths disagree on a value; it should never appear.
`GAP_FILLED device=… from=… to=… seq=51..100 source=DATALOGGER` is printed once MQTT is back after S1.

**Not printed yet:** `OUTBOX_PENDING` (S5), and the path names `MQTT` / `DATALOGGER` (today `LIVE` /
`LANDING`).

For more detail (every batch, every duplicate, every unknown row), start Spring with
`.\mvnw.cmd spring-boot:run "-Dspring-boot.run.arguments=--logging.level.com.fpt.kepware.service=DEBUG"`.

---

## 4. Scenarios

For each one: let `seq` reach about 50, stop the part, wait about 50 seconds, start it again, and watch
for `✔ RECOVERED`. The watcher prints the real window.

### S1. Mosquitto down

**Point to make:** the broker breaks, the DataLogger path fills the gap.

| Part | While down |
|---|---|
| MQTT path | Frozen at 50; Spring log `PATH_STATE_CHANGE path=MQTT to=DOWN reason=MQTT_CONNECTION_LOST` |
| DataLogger path | Keeps counting 51, 52, … |
| InfluxDB | **Keeps counting** (fed from DataLogger) |
| Live view | Frozen at 50 |

After restart: `GAP_FILLED device=DEMO01 from=51 to=100 source=DATALOGGER`; MQTT resumes; the watcher
shows `51..100 (from MQTT 0, DATALOGGER 50)`.

### S2. Spring down

**Point to make:** both paths hold readings until Spring is back; each is stored once.

| Part | While down |
|---|---|
| MQTT path | Messages queue in Mosquitto (persistent session, not acked) |
| DataLogger path | Rows pile up in the landing table |
| InfluxDB | Stuck at 50 |

After restart: `MQTT_INBOX` drains the broker queue, `INGEST_BATCH` lines run until pending is 0, and
`DEDUP_SKIPPED` shows the second copy of each reading being dropped.

### S3. PostgreSQL down (the main one)

**Point to make:** Kepware keeps every reading on its own disk, and the broker keeps its copy too.

| Part | While down |
|---|---|
| MQTT path | Spring can't store → doesn't ack (`MQTT_INBOX not acked`) → broker queue grows |
| DataLogger path | **Store & Forward folder grows** (readings waiting on disk); Kepware Event Log shows DataLogger connection errors |
| InfluxDB | Stuck at 50 |
| Live view | Still moving |

After restart: both drain; the Store & Forward folder shrinks to 0; `51..100` appear once each in
InfluxDB **with their original timestamps** (§5, query B). Store & Forward files are binary, so the
proof is the result, not the file contents.

### S4. InfluxDB down

| Part | While down |
|---|---|
| Both paths | Keep landing rows; pending count rises |
| Spring | `INGEST_RETRY reason=INFLUX_DOWN attempt=n` (backoff up to 30 s) |

After restart: `INGEST_BATCH` until pending is 0, then `✔ RECOVERED`.

### S5 (optional). External Mosquitto down

Stop the `:1884` broker. Storage is unaffected; `OUTBOX_PENDING` grows. After restart, the subscriber
window receives `51..100` in order.

### S6 (optional). Kepware restart: the honest gap

Both paths stop, so nothing can be stored. The demo shows it is **recorded, not hidden**:
`GAP_UNRECOVERABLE seconds≈30 reason=KEPWARE_DOWN` and `SEQ_RESET` (the Simulator counter restarts;
a real PLC counter would not).

---

## 5. Proof queries (end of demo)

**A. No missing readings, per asset (PostgreSQL, first copies only)**

```sql
SELECT split_part(item_id, '.', 1) AS asset, min(num_value)::bigint AS from_seq,
       max(num_value)::bigint AS to_seq, count(*) AS stored,
       max(num_value)::bigint - min(num_value)::bigint + 1 - count(*) AS missing
FROM telemetry_landing
WHERE item_id LIKE '%.Monitored.seq' AND item_ts >= :demo_start AND duplicate IS NOT TRUE
GROUP BY 1 ORDER BY 1;                          -- missing = 0 (except S6)
```

**B. Readings arrived late but kept their original time**

```sql
SELECT source, num_value::bigint AS seq, item_ts AS read_at, inserted_at AS stored_at,
       inserted_at - item_ts AS waited
FROM telemetry_landing
WHERE item_id = 'DEMO01.DEMO01.Monitored.seq' AND num_value BETWEEN 49 AND 53
ORDER BY item_ts, source;
-- read_at is 1 s apart; during S3 stored_at is ~50 s later (they waited)
```

**C. Which path supplied each reading**

```sql
SELECT split_part(item_id, '.', 1) AS asset, source,
       min(num_value)::bigint AS from_seq, max(num_value)::bigint AS to_seq, count(*) AS readings
FROM telemetry_landing
WHERE item_id LIKE '%.Monitored.seq' AND item_ts >= :demo_start AND duplicate IS NOT TRUE
GROUP BY 1, 2 ORDER BY 1, 2;
```

**D. Same in InfluxDB**

```sql
SELECT channel, count(DISTINCT seq) AS stored_seq, max(seq) - min(seq) + 1 AS expected
FROM device_telemetry_v2 WHERE time >= :demo_start GROUP BY channel;   -- stored_seq = expected
```

Each InfluxDB row is a full snapshot, so a row written for a `temperature` change also carries the
current `seq`. Count **distinct** `seq`, not rows.

---

## 6. Running order and reset

Order (~25 min): baseline 2 min → S1 → S2 → S3 → S4 → (S5, S6) → proof queries.

Reset before a rerun: stop the watcher, clear `demo-logs/`, note a new `:demo_start`. Don't delete
landing rows by hand.
