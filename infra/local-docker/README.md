# Local Docker stack (dev / demo machine with Docker)

PostgreSQL, the main Mosquitto, the "external" Mosquitto and InfluxDB 3 Core in Docker. **Kepware and the
Spring app run on the host** and reach them on `127.0.0.1`. Ports are bound to `127.0.0.1` only.

| Service | Container | Host port | Notes |
|---|---|---|---|
| PostgreSQL 16 | `kepware-postgres` | 5432 | DB `kepware_alerts`; `001`, `002`, `003` SQL and the `datalogger` role applied on first start |
| Mosquitto (main) | `kepware-mosquitto` | 1883 | Persistence on, queue 100 000 per client |
| Mosquitto (external) | `kepware-mosquitto-external` | 1884 | Receives `kepware/external/#` |
| InfluxDB 3 Core | `kepware-influxdb` | 8181 | **No auth** (dev only); `kepware_telemetry` created on first write |

Dev passwords: `postgres` / `kepware-dev`, `datalogger` / `datalogger-dev`. To change them or a port,
create `infra/local-docker/.env` with any of `PG_PASSWORD`, `DATALOGGER_PASSWORD`, `PG_PORT`, `MQTT_PORT`,
`MQTT_EXTERNAL_PORT`, `INFLUX_PORT` **before the first start** (passwords are set only when the volume is new).

## 1. Start

If something on the host already uses 5432 / 1883 / 1884 / 8181 (a local PostgreSQL or Mosquitto service),
stop it or set another port in `.env`.

```powershell
docker compose -f infra/local-docker/docker-compose.yml up -d
```

```powershell
docker compose -f infra/local-docker/docker-compose.yml ps
```

Check the landing table exists (with `source` and `duplicate`):

```powershell
.\infra\local-docker\psql.ps1 -U postgres -d kepware_alerts -c "\d telemetry_landing"
```

## 2. Kepware (on the host)

**IoT Gateway**: MQTT client agent

- URL `tcp://127.0.0.1:1883`, topic `kepware/cycle`, QoS 1, standard (narrow) message format, so each value
  has `id`, `v`, `q`, `t`.
- Items: the `Monitored` tags of DEMO01–DEMO04 (see [demo guide §2](../../docs/demo-data-loss.md)).

**DataLogger**: needs the PostgreSQL ODBC driver (psqlODBC) on the host, same bitness as Kepware.

- ODBC system DSN: server `127.0.0.1`, port `5432`, database `kepware_alerts`, user `datalogger`,
  password `datalogger-dev`.
- Log group: narrow format, log on data change, table `telemetry_landing`, timestamps in **UTC** (turn off
  "use local time"). Map `_NAME` → `item_id`, `_VALUE` → `str_value`, `_QUALITY` → `quality`,
  `_TIMESTAMP` → `item_ts`, `_NUMERICID` → `dl_numeric_id` (an item id, **not** the value; never map it
  to `num_value`). Leave `id`, `num_value`, `inserted_at`, `ingested_at`, `source`, `duplicate` unmapped.
- Store & Forward **on**, folder on a local disk with free space.

## 3. Spring (on the host)

```powershell
$env:DB_PASSWORD = "kepware-dev"; $env:INFLUXDB3_TOKEN = "dev-no-auth"; $env:MQTT_EXTERNAL_ENABLED = "true"; .\mvnw.cmd spring-boot:run
```

Then onboard DEMO01–DEMO04 with `.\infra\demo\setup-demo-assets.ps1` (demo guide §2). Readings of devices that aren't onboarded go to
`dead-letter/unknown-items.jsonl` instead of InfluxDB.

## 4. Demo watcher and checks

The watcher needs `psql`; `psql.ps1` runs it inside the container, so nothing has to be installed:

```powershell
.\infra\demo\demo-watch.ps1 -Psql .\infra\local-docker\psql.ps1 -StoreForwardDir "<Store & Forward folder>" -Assets DEMO01,DEMO02,DEMO03,DEMO04
```

Rows per path:

```powershell
.\infra\local-docker\psql.ps1 -U postgres -d kepware_alerts -c "SELECT source, count(*), max(item_ts) FROM telemetry_landing GROUP BY source;"
```

InfluxDB:

```powershell
docker exec kepware-influxdb influxdb3 query --database kepware_telemetry "SELECT time, device, seq, temperature FROM device_telemetry_v2 ORDER BY time DESC LIMIT 10"
```

External broker:

```powershell
docker exec kepware-mosquitto-external mosquitto_sub -p 1884 -t "kepware/external/#" -v -C 5
```

## 5. Outage scenarios

Each "down" is one container. Use `stop`/`start` (not `down`), so data volumes stay.

| Scenario (demo guide §4) | Down | Back |
|---|---|---|
| S1 Mosquitto | `docker stop kepware-mosquitto` | `docker start kepware-mosquitto` |
| S2 Spring | Ctrl+C in the Spring window | run the Spring command again |
| S3 PostgreSQL | `docker stop kepware-postgres` | `docker start kepware-postgres` |
| S4 InfluxDB | `docker stop kepware-influxdb` | `docker start kepware-influxdb` |
| S5 External Mosquitto | `docker stop kepware-mosquitto-external` | `docker start kepware-mosquitto-external` |

`docker stop` shuts Mosquitto down cleanly, so its queue is saved. A hard kill (`docker kill`) can lose
up to `autosave_interval` (5 s) of queued messages on the MQTT path; DataLogger still has them.

## 6. Reset

Stop and keep data: `docker compose -f infra/local-docker/docker-compose.yml stop`

Wipe everything (all telemetry, alerts, queues; the SQL scripts run again on next start):

```powershell
docker compose -f infra/local-docker/docker-compose.yml down -v
```

Kepware's Store & Forward folder is on the host and is not touched by this.
