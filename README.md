# kepware

A Spring Boot (`4.1.2`, Java `21`) REST API and telemetry pipeline for managing a Kepware server (Configuration API + no-data-loss telemetry ingestion into PostgreSQL and InfluxDB 3 Core + SQL querying & CSV export).

> **Direction:** every reading travels two independent paths into one PostgreSQL inbox: Kepware IoT Gateway → Mosquitto → Spring (main path) and Kepware DataLogger + Store & Forward → PostgreSQL (safety net). Spring's `TelemetryIngestor` stores each reading once in InfluxDB and forwards to an external Mosquitto. See [docs/datalogger-architecture-v7.md](docs/datalogger-architecture-v7.md) and [docs/adr/0001-datalogger-storage-path.md](docs/adr/0001-datalogger-storage-path.md).

## Requirements & Feature Coverage (15 Requirements)

| # | Feature | Status | Implementation |
|---|---|---|---|
| 1 | CRUD operations for Kepware channels via REST API | Implemented | `ChannelController` (`/api/channels`) |
| 2 | Create/Update/Delete devices in Kepware when assets are registered | Implemented | `AssetController` (`/api/assets`) |
| 3 | Create/Update/Delete group signals and signals based on Asset | Implemented | `SignalController` (`/api/assets/{asset}/signal-groups...`) |
| 4 | Configure MQTT clients and REST servers in Kepware IoT Gateway | Implemented | `IotGatewayController` (`/api/iot-gateway/...`) |
| 5 | Configure MQTT clients with `CYCLE` and `ON_CHANGE` modes | Implemented | `IotGatewayService` (`PublishMode`) |
| 6 | Subscribe to agent callback topics and process messages | Implemented (becoming the MQTT inbox into `telemetry_landing`) | `MqttSubscriberService`, `KepwarePayloadParser`, `TelemetryProcessingService`; storage by `TelemetryIngestor` |
| 7 | Export data from InfluxDB 3 to CSV | Implemented | `CsvExportService`, `GET /api/telemetry/export/csv` |
| 8 | Read/write OPC-UA tag values via Eclipse Milo | Implemented | `OpcUaController`, `OpcUaClientService` (`/api/opcua/...`) |
| 9 | Enable or disable assets via OPC-UA write operations | Implemented | `AssetController` (`GET /status`, `PUT /enable`, `PUT /disable` via `_System._Enabled`) |
| 10 | Implement local caching for frequently accessed data | Implemented | Caffeine + Spring Cache (`CacheConfig`, `CacheController` `/api/cache/...`) |
| 11 | Configure retry mechanism for Kepware API calls | Implemented | Spring Framework 7 `RetryTemplate` in `KepwareClient` (exponential backoff on socket drops / 5xx) |
| 12 | Improve error handling and structured logging | Implemented | `ApiError`, `OpcUaException`, `AlertRuleException`, `GlobalExceptionHandler`, `CorrelationIdFilter`, structured logs (`json-logs` profile) |
| 13 | CRUD multi-condition asset alert rules (CSV folder + in-memory cache) & dual PostgreSQL / InfluxDB 3 alert storage | Implemented | `CsvAlertRuleStore`, `AlertRuleController` (`/api/alert-rules`), `AlertController` (`/api/alerts`), `AlertRuleService`, `AlertStorageDispatcher`, `InfluxDbAlertStorageService` |
| 14 | Evaluate business rules using sandboxed, pre-compiled MVEL expression engine | Implemented | `MvelRuleEngine`, `RuleExpressionBuilder`, `AlertEvaluationService` (moving into the `TelemetryIngestor` loop) |
| 15 | Dynamic per-file CSV signal filtering via MVEL producing a new filtered CSV file | Implemented | `CsvFilterService`, `POST /api/telemetry/filter/csv`, `POST /api/telemetry/export/csv/filtered`, `GET /api/telemetry/export/csv?expression=...` |
| 16 | Zero-config CSV device onboarding (1:1 channel per `serial_number`, template + Simulator fallback, idempotent upsert) | Implemented | `OnboardingController` (`/api/onboarding/...`), `DeviceOnboardingService`, `DeviceTemplateCatalog`, `OnboardingCsvParser`, `DeviceRegistryCache` |

## Names: Our API vs Kepware

| Our API | Kepware | Controller | Service |
|---|---|---|---|
| channel | channel | `ChannelController` | `ChannelService` |
| asset | device | `AssetController` | `DeviceService` |
| signal group | tag group | `SignalController` | `SignalService` |
| signal | tag | `SignalController` | `SignalService` |
| IoT Gateway MQTT client / REST server / IoT item | same | `IotGatewayController` | `IotGatewayService` |
| telemetry status / snapshots / SQL query / CSV export | MQTT + DataLogger → PostgreSQL → InfluxDB 3 | `TelemetryController` | `InfluxDbTelemetryService`, `CsvExportService` (ingestion: `TelemetryIngestor`) |

## IoT Gateway Publish Mode & Telemetry Pipeline

`publishMode` is `CYCLE` or `ON_CHANGE`:

- **MQTT client:** `CYCLE` publishes every `publishRateMs` (Kepware "Interval"). `ON_CHANGE` publishes only changed values (Kepware "On Data Change"). Optional `publishFormat` sets Kepware's payload format (`NARROW` = `0` changed tags buffered, `WIDE` = `1` every enabled tag in every publish).
- **IoT item:** `CYCLE` sends the value on every scan (Kepware "Send every scan"). `ON_CHANGE` sends only when the value changes by more than `deadbandPercent`.
- **Snapshot merging:** When an `ON_CHANGE` payload carries only the changed tag(s), `DeviceSnapshotCache` merges them with the device's last-known values so every point written to **InfluxDB 3 Core** (`device_telemetry`) contains the full set of tags at a single timestamp.

IoT item names come from the tag: `Channel1.Asset001.Temp` becomes `Channel1_Asset001_Temp`.

## How Requests Flow

```text
Config CRUD:  Controller -> Service -> Caffeine Cache -> KepwareClient (RetryTemplate) -> Kepware Config API (:57512)
Onboarding:   OnboardingController -> DeviceOnboardingService -> Kepware Config API + PostgreSQL + DeviceRegistryCache
MQTT path:    Kepware IoT Gateway -> Mosquitto (:1883) -> MqttSubscriberService (manual ack after insert) -> PostgreSQL telemetry_landing (+ live-view cache)
Safety net:   Kepware DataLogger (Store & Forward) -> PostgreSQL telemetry_landing
Storage:      TelemetryIngestor (dedup by item_id + timestamp) -> DeviceSnapshotCache -> InfluxDB 3 (:8181) / telemetry.lp
Alerts:       TelemetryIngestor -> AlertEvaluationService (MVEL sandbox, late flag) -> AlertStorageDispatcher -> PostgreSQL (alert_events) & InfluxDB 3 (asset_alerts / alerts.lp)
External:     TelemetryIngestor -> external_mqtt_outbox -> ExternalMqttBridgeService -> external Mosquitto (:1884)
Read/Query:   TelemetryController / SqlQueryController (/api/sql/query) / DeadLetterController (/api/dlq) -> InfluxDB 3 / PostgreSQL / CsvFilterService / CsvExportService
```

- `KepwareClient` executes all Configuration API calls (`get`, `list`, `create`, `update`, `delete`) with exponential-backoff retry on transient socket drops / `5xx` (never retrying `4xx`).
  - `update` reads the object's `PROJECT_ID` first because Kepware requires it.
  - Because Kepware sometimes applies a write and drops the connection, `KepwareClient` verifies writes/deletes with a follow-up read.
- **Metadata caching:** Caffeine caches slow-changing Config API reads (`channels`, `devices`, `tagGroups`, `signals`, `iotAgents`, `iotItems`) with automatic `@CacheEvict` on mutations. Live MQTT telemetry, InfluxDB 3 queries, and live OPC-UA reads/writes/status are **never** cached.
- **Alert rules (CSV folder + in-memory cache):** `CsvAlertRuleStore` scans `*.csv` files in `alerts.rules.directory` (default `./alert-rules`, template in [sample-rules.csv](alert-rules/sample-rules.csv)) for always-on rules, validates and compiles `STRUCTURED`/`MVEL` expressions into an immutable in-memory cache (`RuleCacheSnapshot`), and loads hand edits only on `POST /api/alert-rules/reload` (polling via `alerts.rules.auto-reload-enabled` is off by default so the API is the only writer; `PUT` with `expectedUpdatedAt` returns 409 if another user saved first). REST CRUD operations (`POST`/`PUT`/`PATCH`/`DELETE /api/alert-rules`) write atomically back to CSV (`default-file: alert-rules.csv`, or each rule's owning CSV file) and update the cache immediately. Triggered operational alerts (`alert_events`) remain stored in PostgreSQL and InfluxDB 3.
- `GlobalExceptionHandler` returns a consistent `ApiError` JSON payload with `correlationId` (`X-Correlation-Id`), mapping Kepware `404`/`400`/`409`/`5xx` and OPC-UA errors to accurate HTTP statuses. Run with `--spring.profiles.active=json-logs` for ECS structured JSON logs.

## Zero-Config CSV Device Onboarding

Clients do not need to manage Kepware channels, devices, tag groups, tags, or IoT Gateway items manually. Instead, provide a business-level CSV (see [sample-devices.csv](sample-devices.csv) in the project root):

```csv
device_type,serial_number,device_name,monitors,device_address,publish_mode
Pump,SN-PUMP-001,Cooling Pump Line 1,"temperature;pressure;flow_rate",,CYCLE
CNC_Machine,SN-CNC-001,CNC Mill A,"temperature;spindle_speed;vibration;load_percent",,CYCLE
Motor,SN-MTR-001,Conveyor Motor 1,ALL,,ON_CHANGE
Environmental_Sensor,SN-ENV-001,Cleanroom Sensor North,"temperature;humidity;co2_ppm",,ON_CHANGE
```

### CSV Columns

| Column | Required | Description |
|---|---|---|
| `device_type` | Yes | Logical equipment profile (built-in: `Pump`, `CNC_Machine`, `Motor`, `Power_Meter`, `Environmental_Sensor`, `Modbus_Pump`, or custom templates under `onboarding.templates-directory` / `PUT /api/onboarding/templates/{deviceType}`) |
| `serial_number` | Yes | Unique physical device ID — maps **1:1** to the Kepware **channel name** (`1 channel = 1 device`). Repeated rows with the same `serial_number` are merged automatically |
| `device_name` | Yes | Display name (used as the Kepware device name inside its channel and tagged on InfluxDB 3 points) |
| `monitors` | No | Metrics to monitor separated by `;`, `\|`, or `,` (or `ALL` / blank to enable all metrics in the device template). Unknown types/metrics fall back to Kepware `Simulator` addresses (`R0`, `R1`, ...) when `onboarding.allow-simulator-fallback=true` |
| `device_address` | Conditional | Network/PLC address (e.g., `192.168.1.10.1` for `Modbus_Pump`); optional for `Simulator` templates (defaults to `"1"`) |
| `publish_mode` | No | `CYCLE` or `ON_CHANGE` (defaults to template / `onboarding.default-publish-mode`) |

### Upload & Query Endpoints

- **Preview (dry run, no Kepware/DB writes):** `POST /api/onboarding/import?dryRun=true` (`multipart/form-data`, field `file`)
- **Import & provision (idempotent upsert):** `POST /api/onboarding/import` (`multipart/form-data`, field `file`) — or use the **Device Onboarding** tab at `http://localhost:8080/`
- **List / inspect onboarded devices:** `GET /api/onboarding/devices`, `GET /api/onboarding/devices/{serialNumber}`
- **Query / export InfluxDB 3 telemetry by serial number:** `GET /api/onboarding/devices/{serialNumber}/telemetry`, `GET /api/onboarding/devices/{serialNumber}/export/csv` (also filterable on `GET /api/telemetry/query?serialNumber=...&deviceType=...`)
- **Manage device templates:** `GET /api/onboarding/templates`, `PUT /api/onboarding/templates/{deviceType}`

## Run

1. Set the required environment variables (or configure an ignored `application-local.yml`):
   ```powershell
   $env:DB_PASSWORD      = "your_db_password"
   $env:KEPWARE_PASSWORD = "your_kepware_password"
   $env:INFLUXDB3_TOKEN  = "your_influxdb3_token"
   $env:ALERT_RULES_DIR  = ".\alert-rules"   # optional (default: ./alert-rules)
   ```
2. Start Spring Boot:
   ```powershell
   .\mvnw.cmd spring-boot:run
   ```
3. Open the built-in InfluxDB 3 Telemetry & Alerts Explorer in your browser at `http://localhost:8080/`.

## Documentation & Utilities

- [sample-devices.csv](sample-devices.csv) — Ready-to-upload sample CSV for zero-config device onboarding
- [docs/datalogger-architecture-v7.md](docs/datalogger-architecture-v7.md) — storage architecture, phases, open questions
- [docs/demo-data-loss.md](docs/demo-data-loss.md) — 4-asset demo proving no data loss
- [docs/adr/0001-datalogger-storage-path.md](docs/adr/0001-datalogger-storage-path.md) — why the storage path changed
- [ARCHITECTURE_DIAGRAMS.md](ARCHITECTURE_DIAGRAMS.md) — architecture & Mermaid flow diagrams
- [test.http](test.http) — Ready-to-run HTTP requests for every endpoint
