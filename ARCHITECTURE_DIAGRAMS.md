# System Architecture & Flow Diagrams (Kepware Integration Platform)

Mermaid diagrams for the Spring Boot (`4.1.2`, Java `21`) backend. Every reading travels **two
independent paths into one PostgreSQL inbox**: Kepware IoT Gateway → Mosquitto → Spring (main path) and
Kepware DataLogger + Store & Forward → PostgreSQL (safety net). `TelemetryIngestor` stores each reading
once in InfluxDB 3. Sections 1–4 show that storage path (design:
[docs/datalogger-architecture-v7.md](docs/datalogger-architecture-v7.md)); sections 5–11 show the rest
of the application.

---

## 1. High-Level System Architecture

```mermaid
flowchart TB
    subgraph Kepware["Kepware Server"]
        Dev["Channel &lt;serial&gt; / Device &lt;device_name&gt; / Monitored tags"]
        GW["IoT Gateway MQTT (QoS 1)"]
        DL["DataLogger (narrow)"]
        SF[("Store & Forward file (disk)")]
        Cfg["Config API (:57512)"]
        Ua["OPC-UA (:49320)"]
    end

    Broker["Mosquitto (:1883)"]
    Ext["External Mosquitto (:1884)"]

    subgraph Storage["Storage"]
        Landing[("PostgreSQL telemetry_landing + reading_key")]
        PG[("PostgreSQL alert_events, external_mqtt_outbox, onboarded_devices")]
        Influx[("InfluxDB 3 device_telemetry, asset_alerts")]
    end

    subgraph Spring["Spring Boot (:8080), single instance"]
        Inbox["MQTT inbox (MqttSubscriberService, manual ack after insert)"]
        LiveCache["Live-view cache"]
        Ingest["TelemetryIngestor (dedup, one transaction)"]
        Alerts["AlertEvaluationService + AlertStorageDispatcher"]
        Bridge["ExternalMqttBridgeService"]
        Api["REST API: onboarding, Kepware CRUD, OPC-UA, alert rules, query/export, SQL"]
    end

    Dev --> GW --> Broker --> Inbox
    Inbox --> Landing
    Inbox --> LiveCache
    Dev --> DL
    DL --> Landing
    DL -- "PostgreSQL down" --> SF
    SF -- "drain" --> Landing
    Landing --> Ingest --> Influx
    Ingest --> Alerts --> PG
    Ingest --> PG
    PG --> Bridge --> Ext
    Api --> Cfg
    Api --> Ua
    Api --> Influx
    Api --> PG
```

---

## 2. MQTT Inbox and Ingest Transaction

```mermaid
sequenceDiagram
    participant Broker as Mosquitto
    participant Inbox as MQTT inbox
    participant DL as DataLogger
    participant PG as PostgreSQL
    participant Ing as TelemetryIngestor
    participant Influx as InfluxDB 3
    participant Alert as AlertEvaluationService

    Broker->>Inbox: message (QoS 1)
    Inbox->>PG: insert one landing row per value (source=MQTT, item_ts = value's t)
    alt insert committed
        Inbox->>Broker: ack
    else PostgreSQL down
        Inbox--xBroker: no ack (broker redelivers)
    end
    DL->>PG: insert landing rows (source=DATALOGGER)

    Ing->>PG: BEGIN; claim pending rows older than 2 s (FOR UPDATE SKIP LOCKED)
    Ing->>PG: INSERT reading_key ON CONFLICT DO NOTHING RETURNING (first copies)
    Ing->>PG: mark other rows duplicate (DEDUP_SKIPPED)
    Ing->>Ing: group by (device, item_ts) -> ingestorSnapshotCache
    Ing->>Influx: write snapshots
    alt Influx retryable failure
        Ing->>PG: ROLLBACK (rows stay pending; backoff 0.5 s .. 30 s)
    end
    Ing->>Alert: evaluateStrict (late=true if older than 60 s)
    Alert->>PG: alert_events (same transaction)
    Ing->>PG: external_mqtt_outbox rows; mark ingested; COMMIT
    opt COMMIT fails
        Ing->>Alert: rehydrate alert state from PostgreSQL
    end
```

---

## 3. Where Readings Wait During an Outage

| Down | MQTT path | DataLogger path | Visible as |
|---|---|---|---|
| Mosquitto | Lost on this path | Keeps every reading | `GAP_FILLED source=DATALOGGER` |
| Spring | Broker queue | Landing pending rows | Both drain on restart; `DEDUP_SKIPPED` |
| PostgreSQL | Broker (no ack) | Store & Forward file | Folder grows, then shrinks to 0 |
| InfluxDB | Landing pending rows | Landing pending rows | `INGEST_RETRY`, then drain |
| Kepware | Not read | Not read | `GAP_UNRECOVERABLE` |

---

## 4. Startup & State Hydration

```mermaid
sequenceDiagram
    participant App as Spring startup
    participant Ing as TelemetryIngestor
    participant Influx as InfluxDB 3
    participant Cache as ingestorSnapshotCache
    participant Alert as AlertEvaluationService
    participant PG as PostgreSQL
    participant Broker as Mosquitto

    App->>Ing: hydrateOnStartup (latest row per onboarded device)
    Ing->>Influx: query latest rows
    Ing->>Cache: hydrate (never overwrites newer values)
    App->>Alert: hydrate active alert states
    Alert->>PG: load open alerts
    App->>Broker: reconnect with the fixed client id (queued messages delivered)
    App->>Ing: start loop (pending landing rows ingested first, in id order)
```

---

## 5. Dead-Letter Queue (DLQ) Inspection & Replay

```mermaid
sequenceDiagram
    participant Caller
    participant Ctrl as DeadLetterController (/api/dlq)
    participant Svc as DeadLetterService
    participant Disp as AlertStorageDispatcher
    participant Files as Dead-Letter Files (./dead-letter/*)
    participant Influx as InfluxDBClient

    alt Inspect DLQ Status
        Caller->>Ctrl: GET /api/dlq/status?limit=20
        Ctrl->>Svc: inspectStatus(limit)
        Svc->>Files: Inspect telemetry.lp, alerts.lp, raw-mqtt.log, alerts-outbox.jsonl
        Svc->>Disp: getOutboxPendingCount()
        Svc-->>Caller: 200 OK (lineCounts, sampleLines, alertOutboxPending)
    else Replay Telemetry Line Protocol
        Caller->>Ctrl: POST /api/dlq/replay/telemetry
        Ctrl->>Svc: replayTelemetryLp()
        Svc->>Files: Read non-blank lines from telemetry.lp
        loop Each Line Protocol record
            Svc->>Influx: writeRecord(line)
        end
        Svc->>Files: Delete telemetry.lp if all succeeded, else rewrite failed lines
        Svc-->>Caller: 200 OK (replayed, failed, remaining, errors)
    else Replay Alert DLQ & Drain Outbox
        Caller->>Ctrl: POST /api/dlq/replay/alerts
        Ctrl->>Svc: replayAlerts()
        opt alerts.lp exists & InfluxDB client active
            Svc->>Influx: writeRecord(line) for each line in alerts.lp
            Svc->>Files: Delete or rewrite failed lines in alerts.lp
        end
        Svc->>Disp: drainPendingAlerts()
        Disp-->>Svc: postgresDrained count
        Svc-->>Caller: 200 OK (influxReplayed, postgresDrained, postgresRemaining, errors)
    end
```

---

## 6. Zero-Config CSV / JSON Device Onboarding & Deletion

```mermaid
sequenceDiagram
    participant Caller
    participant Ctrl as OnboardingController (/api/onboarding)
    participant Csv as OnboardingCsvParser
    participant Tpl as DeviceTemplateCatalog
    participant Svc as DeviceOnboardingService
    participant Kep as KepwareClient (Config API)
    participant PG as PostgreSQL (onboarded_devices)
    participant Reg as DeviceRegistryCache

    alt Import CSV / Batch JSON / Single Device
        Caller->>Ctrl: POST /api/onboarding/import (multipart CSV or JSON) or /devices?dryRun=...
        opt Multipart CSV
            Ctrl->>Csv: parse(reader) & merge rows by serial_number
        end
        Ctrl->>Svc: importDevices(..., dryRun) / onboardDevice(..., dryRun)
        Svc->>Tpl: Resolve DeviceTemplate from ./device-templates/*.json (or Simulator fallback)
        Svc->>Svc: Sanitize 1:1 names (channel=serial_number, device=device_name, group=Monitored)
        alt dryRun == true
            Svc-->>Caller: 200 OK Preview (no Kepware/DB writes)
        else dryRun == false
            Svc->>Kep: Idempotent upsert channel -> device -> Monitored tag group -> snake_case tags
            Svc->>Kep: Ensure MQTT IoT Agent & IoT Items (Channel_Device_Tag)
            Svc->>PG: Save/update OnboardedDeviceEntity + OnboardedMonitorEntity
            Svc->>Reg: register(device)
            Svc-->>Caller: 200 OK OnboardingImportResponse / DeviceProvisioningResult
        end
    else Delete Onboarded Device
        Caller->>Ctrl: DELETE /api/onboarding/devices/{serialNumber}
        Ctrl->>Svc: deleteDevice(serialNumber)
        Svc->>Kep: Delete IoT items & dedicated 1:1 channel (shared MQTT agents preserved)
        Svc->>PG: Delete OnboardedDeviceEntity
        Svc->>Reg: unregister(DeviceKey)
        Svc-->>Caller: 200 OK DeviceDeletionResult
    end
```

---

## 7. Alert Rule CSV Storage, SafeExpressionEngine & Optimistic Locking

```mermaid
sequenceDiagram
    participant Caller
    participant Ctrl as AlertRuleController (/api/alert-rules)
    participant Svc as AlertRuleService
    participant Builder as RuleExpressionBuilder
    participant Engine as MvelRuleEngine + SafeExpressionEngine
    participant Store as CsvAlertRuleStore
    participant CSV as ./alert-rules/*.csv

    Note over Store,CSV: alerts.rules.auto-reload-enabled is false by default (API owns CSV writes)
    alt Startup (@PostConstruct) or Manual Reload (POST /api/alert-rules/reload)
        Store->>CSV: Scan *.csv & read RFC-4180 rows via CsvCodec
        loop Each CSV row
            opt ruleType == STRUCTURED
                Store->>Builder: build(ConditionGroup) -> mvelExpression
            end
            Store->>Engine: compile(mvelExpression) via SafeExpressionEngine AST allowlist
        end
        Store->>Store: Swap immutable RuleCacheSnapshot & publish AlertRuleChangedEvent
    else REST CRUD / Validate / Dry-Run Evaluate
        Caller->>Ctrl: POST / PUT / PATCH / DELETE / validate / evaluate
        Ctrl->>Svc: Execute rule operation
        opt Rule contains expression or ConditionGroup
            opt ruleType == STRUCTURED
                Svc->>Builder: build(ConditionGroup)
            end
            Svc->>Engine: compile(mvelExpression) [blocks unsafe reflection/classes/loops]
        end
        opt Mutation (create / update / enable / delete)
            Note over Store: PUT checks expectedUpdatedAt -> 409 ALERT_RULE_CONFLICT on mismatch
            Store->>CSV: Write temp file & atomic move to owning CSV
            Store->>Store: Swap RuleCacheSnapshot & publish AlertRuleChangedEvent
        end
        Svc-->>Caller: 201 / 200 / 204 (or 400 UNSAFE_MVEL_EXPRESSION / 409 ALERT_RULE_CONFLICT)
    end
```

---

## 8. Telemetry Query, Dynamic CSV Filtering & Read-Only SQL

```mermaid
sequenceDiagram
    participant Caller
    participant TelCtrl as TelemetryController (/api/telemetry)
    participant SqlCtrl as SqlQueryController (/api/sql/query)
    participant SqlSvc as SqlQueryService
    participant Influx as InfluxDbTelemetryService
    participant PG as PostgreSQL
    participant RuleSvc as AlertRuleService
    participant Filter as CsvFilterService (SafeExpressionEngine)
    participant Csv as CsvExportService

    alt Telemetry Query / Filtered Export
        Caller->>TelCtrl: GET /query, GET /export/csv, or POST /export/csv/filtered
        opt expression or ruleId or conditionGroup provided
            TelCtrl->>RuleSvc: resolveDynamicExpression(...)
        end
        TelCtrl->>Influx: queryRecent(...) / queryForExport(...) [SQL over Arrow Flight]
        Influx-->>TelCtrl: Rows from device_telemetry
        opt Filtered
            TelCtrl->>Filter: filterRows(rows, resolvedExpr)
        end
        opt tags=... projection (after filter)
            TelCtrl->>Csv: selectTags(rows, tags)
        end
        TelCtrl-->>Caller: JSON rows or streamed UTF-8 text/csv (+ X-Total-Rows, X-Matched-Rows)
    else Upload CSV & Filter
        Caller->>TelCtrl: POST /api/telemetry/filter/csv (multipart CSV + expression/ruleId)
        TelCtrl->>RuleSvc: resolveDynamicExpression(...)
        TelCtrl->>Filter: filterCsv(reader, writer, resolvedExpr)
        TelCtrl-->>Caller: Filtered UTF-8 CSV download
    else Hand-Written Read-Only SQL
        Caller->>SqlCtrl: POST /api/sql/query (database=influx|postgres, sql)
        SqlCtrl->>SqlSvc: query(request)
        SqlSvc->>SqlSvc: requireSingleSelect() [only single SELECT or WITH]
        alt database == influx
            SqlSvc->>Influx: queryRawSql(sql, limit)
        else database == postgres
            SqlSvc->>PG: TransactionTemplate(readOnly=true) + statement_timeout=10000ms
        end
        SqlSvc-->>SqlCtrl: Rows
        SqlCtrl-->>Caller: JSON array or text/csv (if Accept: text/csv)
    end
```

---

## 9. Kepware Config API CRUD, Caffeine Caching & Retry

```mermaid
sequenceDiagram
    participant Caller
    participant Ctrl as Channel / Asset / Signal / IotGateway / Cache Controllers
    participant Cache as Caffeine Cache (TTL 60s, max 500)
    participant Svc as Config Service
    participant Client as KepwareClient (RetryTemplate)
    participant Kep as KEPServerEX Config API (:57512)

    alt Read Metadata (channels, devices, tagGroups, signals, iotAgents, iotItems)
        Caller->>Ctrl: GET /api/...
        Ctrl->>Cache: @Cacheable lookup
        alt Cache Hit
            Cache-->>Caller: Cached metadata
        else Cache Miss
            Cache->>Svc: Invoke service
            Svc->>Client: get() / list()
            loop RetryTemplate (max 3 attempts, 300ms x 2.0 backoff)
                Client->>Kep: HTTP GET
                Note over Client,Kep: Retries 5xx & ResourceAccessException; fails fast on 4xx
            end
            Client-->>Cache: JSON payload
            Cache-->>Caller: 200 OK
        end
    else Mutate Metadata or Flush Cache
        Caller->>Ctrl: POST / PUT / DELETE /api/... or DELETE /api/cache
        Ctrl->>Svc: Mutate object
        opt PUT update
            Svc->>Client: GET existing object for PROJECT_ID
        end
        Svc->>Client: POST / PUT / DELETE (with follow-up GET verification if socket drops)
        Svc->>Cache: @CacheEvict (cascade evict child caches)
        Ctrl-->>Caller: 201 / 200 / 204
    end
```

---

## 10. OPC-UA Direct Tag Read/Write & Asset Enable/Disable

```mermaid
sequenceDiagram
    participant Caller
    participant OpcCtrl as OpcUaController (/api/opcua)
    participant AssetCtrl as AssetController (/api/assets/{name})
    participant OpcUa as OpcUaClientService (Eclipse Milo)
    participant Server as KEPServerEX OPC-UA (:49320)

    alt Direct Tag Read / Batch Read / Typed Write
        Caller->>OpcCtrl: GET /tags, POST /tags/read, or POST /tags/write
        OpcCtrl->>OpcUa: readTag / readTags / writeTag
    else Asset Runtime Status / Enable / Disable
        Caller->>AssetCtrl: GET /status, PUT /enable, or PUT /disable
        AssetCtrl->>OpcUa: getAssetStatus / setAssetEnabled (ns=2;s={channel}.{asset}._System._Enabled)
    end

    opt Not connected (lazy connect)
        OpcUa->>Server: Discover endpoints & open session
    end
    alt Read
        OpcUa->>Server: readValues(TimestampsToReturn.Both, nodeIds)
        Server-->>OpcUa: DataValue(s) + StatusCode
    else Typed Write
        OpcUa->>Server: Read AttributeId.DataType (cached per nodeId)
        OpcUa->>OpcUa: Coerce JSON value to target OpcUaDataType Variant
        OpcUa->>Server: writeValues(nodeId, DataValue)
        Server-->>OpcUa: StatusCode
    end
    OpcUa-->>Caller: 200 OK (or 503 OPCUA_READ_FAILED / OPCUA_WRITE_FAILED)
```

---

## 11. Correlation ID Logging & Unified Error Handling

```mermaid
sequenceDiagram
    participant Caller
    participant Filter as CorrelationIdFilter
    participant MDC as SLF4J MDC + Logs
    participant Ctrl as REST Controller
    participant Advice as GlobalExceptionHandler

    Caller->>Filter: HTTP Request (optional X-Correlation-Id)
    Filter->>Filter: Reuse header or generate UUID
    Filter->>MDC: MDC.put("correlationId", id)
    Filter->>Caller: Set response header X-Correlation-Id
    Filter->>Ctrl: chain.doFilter(request, response)
    alt Exception thrown
        Ctrl-->>Advice: Exception (Validation, Kepware 4xx/5xx, OPC-UA, AlertRule, IllegalState)
        Advice->>MDC: Structured log with correlationId
        Advice-->>Caller: ApiError JSON (timestamp, status, errorCode, message, path, correlationId, details)
    else Success
        Ctrl-->>Caller: Normal HTTP Response
    end
    Filter->>MDC: finally -> MDC.remove("correlationId")
```
