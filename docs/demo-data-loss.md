# Demo: No Data Lost (4 assets, ~25 min)

> Goes with [datalogger-architecture-v6.md](datalogger-architecture-v6.md). Runs only after phase 1 is built.
> One goal: **show that every reading survives when any one part is stopped.**

---

## 1. The idea in one picture

```
Kepware ──(DataLogger + Store & Forward)──> PostgreSQL landing ──> Spring ──> InfluxDB      STORAGE PATH
   └─────(IoT Gateway)──> Mosquitto ──> Spring live view                                    LIVE PATH (display only)
```

Each asset has a counter tag `seq` that goes up by 1 every second. It is the reading's id.
If `seq` 51…100 are all in InfluxDB after an outage, nothing was lost.

**Where readings wait while something is down:**

| Stopped | Readings wait in | You can see it with |
|---|---|---|
| Mosquitto | Nowhere: storage doesn't use Mosquitto | Influx keeps counting; only the live view freezes |
| Spring | PostgreSQL `telemetry_landing` (rows not ingested yet) | `pending` count rising |
| InfluxDB | PostgreSQL `telemetry_landing` | `pending` count rising |
| PostgreSQL | Kepware's Store & Forward file on disk | Store & Forward folder size growing |

---

## 2. Setup

- 4 Simulator assets: serial = device name = `DEMO01`–`DEMO04` (one channel and one device each,
  so item ids look like `DEMO01.DEMO01.Monitored.seq`), tags `seq`
  (`RAMP(1000, 0, 2147483647, 1)`), `temperature`, `pressure`. Scan rate 500 ms.
- Open 3 windows side by side:
  1. **Watcher** (`infra/demo/demo-watch.ps1`, §3): the main screen for the audience.
  2. **Spring log**, filtered to the demo markers.
  3. **Windows Services** (or however you normally stop and start each component).

---

## 3. The watcher (demo only)

A small PowerShell script, **not** part of the product and not a service: run it in a terminal for the
demo and close it after. It runs outside Spring, so it keeps reporting when Spring is down.

Every 2 seconds it checks each part, and prints one line when something changes:

| Checks | How |
|---|---|
| Mosquitto up? | TCP connect to `127.0.0.1:1883` |
| Spring up? + live `seq` | `GET http://127.0.0.1:8080/api/telemetry/snapshots` |
| PostgreSQL up? + stored `seq` + `pending` rows | `psql` query on `telemetry_landing` |
| InfluxDB up? + stored `seq` | `POST http://127.0.0.1:8181/api/v3/query_sql` |
| Store & Forward size | Size of the DataLogger Store & Forward folder (path set in the script) |

What it prints:

```
10:02:10  MQTT UP   SPRING UP   PG UP   INFLUX UP   S&F 0 KB   pending 0
          seq     live  postgres  influx
          DEMO01    50        50      50
          DEMO02    50        50      50
          ...
10:02:12  !!! POSTGRES DOWN   at seq DEMO01=50 DEMO02=50 DEMO03=50 DEMO04=50
10:02:30  ... S&F 38 KB   live 68   postgres 50   influx 50        (readings waiting on disk)
10:03:02  +++ POSTGRES UP     at seq DEMO01=100 ...   outage window = 51..100
10:03:09  ✔  RECOVERED DEMO01 51..100: postgres 50/50  influx 50/50
          ✔  RECOVERED DEMO02 51..100: postgres 50/50  influx 50/50   ...
```

- On **DOWN** it beeps and remembers each asset's last stored `seq`.
- On **UP** it waits until `pending` is 0, then counts the window in PostgreSQL and in InfluxDB.
  If any `seq` is missing it prints `✘ MISSING DEMO02 seq 73,74` in red.
- It also writes everything to `./demo-logs/watch-<date>.log`.

Machine-specific values are script parameters, set on the demo machine (nothing is hard-coded):

```powershell
.\infra\demo\demo-watch.ps1 -StoreForwardDir "<Kepware Store & Forward folder>" -Psql "psql" -Assets DEMO01,DEMO02,DEMO03,DEMO04
```

- `-StoreForwardDir`: only the folder's total size is read. If it is empty or wrong, the watcher shows
  `S&F ?` and keeps running.
- `-Psql`: `psql` if it is on PATH, otherwise the full path to `psql.exe`.
- PostgreSQL and InfluxDB connection details come from the same environment variables Spring uses
  (`DB_URL`, `DB_USERNAME`, `DB_PASSWORD`, `INFLUXDB3_HOST`, `INFLUXDB3_TOKEN`), with the same defaults.

---

## 4. Scenarios

For each one: let `seq` reach about 50, stop the part, wait about 50 seconds, start it again,
and watch for `✔ RECOVERED`. The exact numbers will differ; the watcher prints the real window.

### S1. Mosquitto down

**Point to make:** the broker is no longer on the storage path, so stopping it loses nothing.

| Part | While down |
|---|---|
| Kepware / DataLogger | Normal |
| Store & Forward | 0 KB |
| PostgreSQL | `seq` keeps rising 51, 52, … |
| Spring | Log: `PATH_STATE_CHANGE path=LIVE to=DOWN reason=MQTT_CONNECTION_LOST` |
| InfluxDB | `seq` keeps rising: **51…100 are written while the broker is down** |
| Live view | Frozen at 50 |

After restart: `PATH_STATE_CHANGE path=LIVE to=HEALTHY`; live jumps to the current value. No catch-up
is needed, because nothing was waiting.

### S2. Spring down

**Point to make:** readings pile up in PostgreSQL and are ingested when Spring comes back.

| Part | While down |
|---|---|
| Kepware / DataLogger | Normal |
| Store & Forward | 0 KB |
| PostgreSQL | `seq` rising; `pending` rising (4 assets × 3 tags = 12 rows/s) |
| Spring | Down: the watcher shows `!!! SPRING DOWN` |
| InfluxDB | Stuck at 50 |
| Live view | Unavailable |

After restart, the Spring log shows `INGEST_LATE_DATA DEMO01 rows=150 ...`, then `INGEST_BATCH`
lines until `pending` is 0. The watcher then prints `✔ RECOVERED 51..100`.

### S3. PostgreSQL down (the main one)

**Point to make:** Kepware keeps every reading on its own disk until the database is back.

| Part | While down |
|---|---|
| Kepware / DataLogger | Kepware Event Log shows DataLogger connection errors |
| Store & Forward | **Folder size grows** (the readings waiting on disk) |
| PostgreSQL | Down: stored `seq` frozen at 50 |
| Spring | Log: `PATH_STATE_CHANGE path=LANDING to=BACKING_UP reason=POSTGRES_DOWN`; ingest paused |
| InfluxDB | Stuck at 50 |
| Live view | **Still moving** (MQTT doesn't use PostgreSQL) |

After restart: the Store & Forward folder shrinks back to 0, PostgreSQL jumps 50 → 100, then
InfluxDB catches up. Store & Forward files are binary, so you can't see the `seq` values inside them;
the proof is that 51…100 appear afterwards **with their original timestamps** (§5, query B).

### S4. InfluxDB down

**Point to make:** PostgreSQL holds the readings; Spring retries until InfluxDB is back.

| Part | While down |
|---|---|
| Kepware / DataLogger, Store & Forward | Normal, 0 KB |
| PostgreSQL | `seq` rising; `pending` rising |
| Spring | Log: `INGEST_RETRY reason=INFLUX_DOWN attempt=n` (backoff up to 30 s) |
| InfluxDB | Down |
| Live view | Moving |

After restart: `INGEST_BATCH` lines until `pending` is 0, then `✔ RECOVERED`.

### S5 (optional). Kepware restart: the honest gap

While Kepware itself restarts, no readings are taken, so nothing can be stored. The demo shows that
this is **recorded, not hidden**: `GAP_UNRECOVERABLE seconds≈30 reason=KEPWARE_DOWN` and
`SEQ_RESET` (the Simulator counter restarts at 0; a real PLC counter would not).

---

## 5. Proof queries (end of demo)

**A. No missing readings, per asset (PostgreSQL)**

```sql
WITH s AS (
  SELECT split_part(item_id, '.', 1) AS asset, num_value::bigint AS seq
  FROM telemetry_landing
  WHERE item_id LIKE '%.Monitored.seq' AND item_ts >= :demo_start
  GROUP BY 1, 2)                                  -- Store & Forward replays count once
SELECT asset, min(seq), max(seq), count(*) AS stored,
       max(seq) - min(seq) + 1 - count(*) AS missing
FROM s GROUP BY asset ORDER BY asset;             -- missing = 0 (except S5)
```

**B. Readings arrived late but kept their original time (PostgreSQL)**

```sql
SELECT num_value::bigint AS seq, item_ts AS read_at, inserted_at AS stored_at,
       inserted_at - item_ts AS waited
FROM telemetry_landing
WHERE item_id = 'DEMO01.DEMO01.Monitored.seq' AND num_value BETWEEN 49 AND 53
ORDER BY item_ts;
-- read_at is 1 s apart; stored_at for 51..53 is ~50 s later (they waited in Store & Forward)
```

**C. Same in InfluxDB**

```sql
SELECT channel, count(DISTINCT seq) AS stored_seq, max(seq) - min(seq) + 1 AS expected
FROM device_telemetry WHERE time >= :demo_start GROUP BY channel;
-- stored_seq = expected (except S5)
```

Each InfluxDB row is a full snapshot of the asset, so a row written for a `temperature` change also
carries the current `seq`. Count **distinct** `seq`, not rows.

---

## 6. Running order and reset

Order (~25 min): baseline 2 min → S1 → S2 → S3 → S4 → (S5) → proof queries.

Reset before a rerun: stop the watcher, clear `demo-logs/`, and note a new `:demo_start` time.
Don't delete landing rows by hand; housekeeping removes them after retention.
