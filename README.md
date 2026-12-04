# kepware

A Spring Boot (`4.1.2`, Java `21`) REST API and telemetry pipeline for managing a Kepware server (Configuration API + IoT Gateway MQTT ingestion + InfluxDB 3 Core SQL storage & CSV export).

## Requirements & Feature Coverage (15 Requirements)

| # | Feature | Status | Implementation |
|---|---|---|---|
| 1 | CRUD operations for Kepware channels via REST API | Implemented | `ChannelController` (`/api/channels`) |
| 2 | Create/Update/Delete devices in Kepware when assets are registered | Implemented | `AssetController` (`/api/assets`) |
| 3 | Create/Update/Delete group signals and signals based on Asset | Implemented | `SignalController` (`/api/assets/{asset}/signal-groups...`) |
| 4 | Configure MQTT clients and REST servers in Kepware IoT Gateway | Implemented | `IotGatewayController` (`/api/iot-gateway/...`) |
| 5 | Configure MQTT clients with `CYCLE` and `ON_CHANGE` modes | Implemented | `IotGatewayService` (`PublishMode`) |
| 6 | Subscribe to agent callback topics and process messages | Implemented | `MqttSubscriberService`, `KepwarePayloadParser`, `DeviceSnapshotCache`, `InfluxDbTelemetryService` |
| 7 | Export data from InfluxDB 3 to CSV | Implemented | `CsvExportService`, `GET /api/telemetry/export/csv` |
| 8 | Read/write OPC-UA tag values via Eclipse Milo | Implemented | `OpcUaController`, `OpcUaClientService` (`/api/opcua/...`) |
| 9 | Enable or disable assets via OPC-UA write operations | Implemented | `AssetController` (`GET /status`, `PUT /enable`, `PUT /disable` via `_System._Enabled`) |
| 10 | Implement local caching for frequently accessed data | Implemented | Caffeine + Spring Cache (`CacheConfig`, `CacheController` `/api/cache/...`) |
| 11 | Configure retry mechanism for Kepware API calls | Implemented | Spring Framework 7 `RetryTemplate` in `KepwareClient` (exponential backoff on socket drops / 5xx) |
| 12 | Improve error handling and structured logging | Implemented | `ApiError`, `OpcUaException`, `AlertRuleException`, `GlobalExceptionHandler`, `CorrelationIdFilter`, structured logs (`json-logs` profile) |
| 13 | CRUD multi-condition asset alert rules (CSV folder + in-memory cache) & dual PostgreSQL / InfluxDB 3 alert storage | Implemented | `CsvAlertRuleStore`, `AlertRuleController` (`/api/alert-rules`), `AlertController` (`/api/alerts`), `AlertRuleService`, `AlertStorageDispatcher`, `InfluxDbAlertStorageService` |
| 14 | Evaluate business rules using sandboxed, pre-compiled MVEL expression engine | Implemented | `MvelRuleEngine`, `RuleExpressionBuilder`, `AlertEvaluationService` (hooked into real-time MQTT pipeline) |
| 15 | Dynamic per-file CSV signal filtering via MVEL producing a new filtered CSV file | Implemented | `CsvFilterService`, `POST /api/telemetry/filter/csv`, `POST /api/telemetry/export/csv/filtered`, `GET /api/telemetry/export/csv?expression=...` |

## Names: Our API vs Kepware

| Our API | Kepware | Controller | Service |
|---|---|---|---|
| channel | channel | `ChannelController` | `ChannelService` |
| asset | device | `AssetController` | `DeviceService` |
| signal group | tag group | `SignalController` | `SignalService` |
| signal | tag | `SignalController` | `SignalService` |
| IoT Gateway MQTT client / REST server / IoT item | same | `IotGatewayController` | `IotGatewayService` |
| telemetry status / snapshots / SQL query / CSV export | MQTT → InfluxDB 3 | `TelemetryController` | `TelemetryProcessingService`, `InfluxDbTelemetryService`, `CsvExportService` |

## IoT Gateway Publish Mode & Telemetry Pipeline

`publishMode` is `CYCLE` or `ON_CHANGE`:

- **MQTT client:** `CYCLE` publishes every `publishRateMs` (Kepware "Interval"). `ON_CHANGE` publishes only changed values (Kepware "On Data Change"). Optional `publishFormat` sets Kepware's payload format (`NARROW` = `0` changed tags buffered, `WIDE` = `1` every enabled tag in every publish).
- **IoT item:** `CYCLE` sends the value on every scan (Kepware "Send every scan"). `ON_CHANGE` sends only when the value changes by more than `deadbandPercent`.
- **Snapshot merging:** When an `ON_CHANGE` payload carries only the changed tag(s), `DeviceSnapshotCache` merges them with the device's last-known values so every point written to **InfluxDB 3 Core** (`device_telemetry`) contains the full set of tags at a single timestamp.

IoT item names come from the tag: `Channel1.Asset001.Temp` becomes `Channel1_Asset001_Temp`.

## How Requests Flow

```text
Config CRUD:  Controller -> Service -> KepwareClient -> Kepware Config API (:57512)
Telemetry:    Kepware IoT Gateway -> Mosquitto (:1883) -> MqttSubscriberService -> DeviceSnapshotCache -> InfluxDB 3 Core (:8181)
Read/Export:  TelemetryController -> InfluxDbTelemetryService (SQL over Arrow Flight) -> JSON or CsvExportService (UTF-8 CSV)
```

- `KepwareClient` executes all Configuration API calls (`get`, `list`, `create`, `update`, `delete`) with exponential-backoff retry on transient socket drops / `5xx` (never retrying `4xx`).
  - `update` reads the object's `PROJECT_ID` first because Kepware requires it.
  - Because Kepware sometimes applies a write and drops the connection, `KepwareClient` verifies writes/deletes with a follow-up read.
- **Metadata caching:** Caffeine caches slow-changing Config API reads (`channels`, `devices`, `tagGroups`, `signals`, `iotAgents`, `iotItems`) with automatic `@CacheEvict` on mutations. Live MQTT telemetry, InfluxDB 3 queries, and live OPC-UA reads/writes/status are **never** cached.
- **Alert rules (CSV folder + in-memory cache):** `CsvAlertRuleStore` scans `*.csv` files in `alerts.rules.directory` (default `./alert-rules`, template in [sample-rules.csv](alert-rules/sample-rules.csv)) for always-on rules, validates and compiles `STRUCTURED`/`MVEL` expressions into an immutable in-memory cache (`RuleCacheSnapshot`), and polls for external file edits (`alerts.rules.scan-interval-ms`, or manually via `POST /api/alert-rules/reload`). REST CRUD operations (`POST`/`PUT`/`PATCH`/`DELETE /api/alert-rules`) write atomically back to CSV (`default-file: alert-rules.csv`, or each rule's owning CSV file) and update the cache immediately. Triggered operational alerts (`alert_events`) remain stored in PostgreSQL and InfluxDB 3.
- `GlobalExceptionHandler` returns a consistent `ApiError` JSON payload with `correlationId` (`X-Correlation-Id`), mapping Kepware `404`/`400`/`409`/`5xx` and OPC-UA errors to accurate HTTP statuses. Run with `--spring.profiles.active=json-logs` for ECS structured JSON logs.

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

- [ARCHITECTURE_DIAGRAMS.md](ARCHITECTURE_DIAGRAMS.md) — Mermaid sequence diagrams (+ [docs/sequence-diagrams.svg](docs/sequence-diagrams.svg))
- [test.http](test.http) — Ready-to-run HTTP requests for every endpoint
