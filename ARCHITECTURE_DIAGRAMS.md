# System Sequence Diagrams (Kepware + MQTT + InfluxDB 3 Architecture)

Sequence diagrams matching the implemented Spring Boot architecture (in-app **MQTT + Last-Known-Value Snapshot Cache + InfluxDB 3 Core + CSV Export** pipeline).

> Visual image version (matching your original 2×3 layout): [docs/sequence-diagrams.svg](docs/sequence-diagrams.svg)

---

## 1. READ (Channels / Assets / Signal Groups / Signals / IoT Gateway)

```mermaid
sequenceDiagram
    participant Caller
    participant Controller
    participant Service
    participant KepwareClient
    participant Kepware

    Caller->>Controller: GET /api/{object}[/{name}]
    Controller->>Service: get...()
    Service->>KepwareClient: get() / list()
    KepwareClient->>Kepware: GET {item} or {collection}
    Kepware-->>KepwareClient: 200 + JSON
    KepwareClient-->>Service: object / list
    Service-->>Controller: object / list
    Controller-->>Caller: 200 + data
```

---

## 2. CREATE

```mermaid
sequenceDiagram
    participant Caller
    participant Controller
    participant Service
    participant KepwareClient
    participant Kepware

    Caller->>Controller: POST /api/{object}
    Controller->>Service: @Valid -> create...()
    Service->>KepwareClient: request -> JSON, create()
    KepwareClient->>Kepware: POST {collection}
    Kepware-->>KepwareClient: OK
    KepwareClient->>Kepware: GET {item}/{name} (confirm exists)
    Kepware-->>KepwareClient: created object
    KepwareClient-->>Service: object
    Service-->>Controller: object
    Controller-->>Caller: 201 Created + object
```

---

## 3. UPDATE

```mermaid
sequenceDiagram
    participant Caller
    participant Controller
    participant Service
    participant KepwareClient
    participant Kepware

    Caller->>Controller: PUT /api/{object}/{oldName}
    Controller->>Service: @Valid -> update...()
    Service->>KepwareClient: request -> JSON, update()
    KepwareClient->>Kepware: GET {item}/{oldName}
    Kepware-->>KepwareClient: PROJECT_ID
    KepwareClient->>Kepware: PUT {item}/{oldName} (body + PROJECT_ID)
    Kepware-->>KepwareClient: OK
    KepwareClient->>Kepware: GET {item}/{newName} (confirm exists)
    Kepware-->>KepwareClient: updated object
    KepwareClient-->>Service: object
    Service-->>Controller: object
    Controller-->>Caller: 200 OK + object
```

---

## 4. DELETE

```mermaid
sequenceDiagram
    participant Caller
    participant Controller
    participant Service
    participant KepwareClient
    participant Kepware

    Caller->>Controller: DELETE /api/{object}/{name}
    Controller->>Service: delete...()
    Service->>KepwareClient: delete()
    KepwareClient->>Kepware: DELETE {item}
    Kepware-->>KepwareClient: OK (or 404 confirm if connection drops)
    KepwareClient-->>Service: void
    Service-->>Controller: void
    Controller-->>Caller: 204 No Content
```

---

## 5. WRITE DATA (`CYCLE` & `ON_CHANGE` — Full 10-Tag Points Without Telegraf)

```mermaid
sequenceDiagram
    participant Sim as Simulator (2 Devices x 10 Tags)
    participant Kepware as Kepware IoT Gateway
    participant Broker as Mosquitto Broker
    participant App as Spring Boot Pipeline
    participant Influx as InfluxDB 3 Core (:8181)

    Sim->>Kepware: scan 10 tags/device (RAMP, SINE, RANDOM, R0001..R0007)
    Note over Kepware: CYCLE (2s) -> kepware/cycle (all 20 tags)
    Note over Kepware: ON_CHANGE -> kepware/onchange (changed tags only)
    Kepware->>Broker: MQTT publish JSON (QoS 1)
    Broker->>App: deliver(topic, payload)
    Note over App: 1. KepwarePayloadParser: filter q=true, normalize double
    Note over App: 2. DeviceSnapshotCache: merge into full 10-tag snapshot
    Note over App: 3. Buffer if under 10 tags, otherwise build 1 Point (10 fields)
    App->>Influx: writePoint(device_telemetry, channel/device/publish_mode, 10 fields, ts)
    Influx-->>App: OK row saved (1 timestamp = all 10 tag columns)
```

---

## 6. READ & EXPORT DATA (SQL Query & CSV Download from InfluxDB 3 Core)

```mermaid
sequenceDiagram
    participant Caller
    participant Controller as TelemetryController
    participant InfluxSvc as InfluxDbTelemetryService
    participant CsvSvc as CsvExportService
    participant Influx as InfluxDB 3 Core (:8181)

    Caller->>Controller: GET /api/telemetry/query or /api/telemetry/export/csv
    Controller->>InfluxSvc: queryRecent(...) or queryForExport(...)
    InfluxSvc->>Influx: SQL via Arrow Flight: SELECT * FROM device_telemetry WHERE ...
    Influx-->>InfluxSvc: Wide table rows (time + channel + device + publish_mode + 10 tags)
    InfluxSvc-->>Controller: List<Map<String, Object>>
    Note over Controller: If /export/csv, stream via CsvExportService (RFC 4180 UTF-8)
    Controller->>CsvSvc: writeCsv(rows, outputStream)
    CsvSvc-->>Caller: 200 OK (JSON rows or text/csv attachment)
```

---
