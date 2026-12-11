# System Architecture & Flow Diagrams (Kepware Integration Platform)

Up-to-date Mermaid architecture and sequence diagrams reflecting the current Spring Boot (`4.1.2`, Java `21`) implementation, including **Zero-Config CSV/JSON Device Onboarding**, **ThingWorx/Kepware Payload Compatibility**, **No-Data-Loss Telemetry Batching & Raw DLQ**, **Event-Time Snapshot Cache & Startup Hydration**, **Two-Tier Alert Outbox & Batching**, **DLQ Inspection/Replay**, **SafeExpressionEngine Sandboxing**, and **Read-Only SQL Querying**.

> Legacy static 2x3 overview SVG (predates onboarding & durability hardening): [docs/sequence-diagrams.svg](docs/sequence-diagrams.svg)

---

## 1. High-Level System Architecture

```mermaid
flowchart TB
    subgraph Edge["External / Edge Systems & Clients"]
        Clients["Browser UI / REST Clients"]
        KepConfig["KEPServerEX Config API (:57512)"]
        KepOpcUa["KEPServerEX OPC-UA (:49320)"]
        KepGateway["KEPServerEX IoT Gateway"]
        TwxRelay["ThingWorx / Relay Publisher"]
        Broker["Mosquitto Broker (:1883, QoS 1)"]
    end

    subgraph App["Spring Boot Application (KepwareApplication)"]
        subgraph Control["Control, Onboarding & OPC-UA"]
            CtrlConfig["Channel / Asset / Signal / IotGateway / Cache Controllers"]
            CtrlOnboard["OnboardingController (/api/onboarding)"]
            CtrlOpcUa["OpcUaController (/api/opcua)"]
            CaffCache["Caffeine Metadata Cache (channels, devices, tagGroups, signals, iotAgents, iotItems)"]
            KepClient["KepwareClient (RetryTemplate)"]
            OnboardSvc["DeviceOnboardingService + DeviceTemplateCatalog + DeviceRegistryCache"]
            OpcUaSvc["OpcUaClientService (Eclipse Milo)"]
        end

        subgraph Telemetry["Telemetry Ingestion & Durability"]
            MqttSub["MqttSubscriberService (Paho cleanSession=false, manualAcks=true)"]
            TelProc["TelemetryProcessingService"]
            Parser["KepwarePayloadParser (Kepware narrow + ThingWorx properties/tags)"]
            SnapCache["DeviceSnapshotCache (newest-wins per-tag event time)"]
            Hydrator["DeviceSnapshotHydrator"]
            InfluxTel["InfluxDbTelemetryService"]
            TelBatch["BatchWriter (influx-batch-writer)"]
        end

        subgraph Alerts["Alerts & Durability"]
            CtrlRule["AlertRuleController (/api/alert-rules)"]
            RuleSvc["AlertRuleService"]
            RuleStore["CsvAlertRuleStore (RuleCacheSnapshot)"]
            Sandbox["RuleExpressionBuilder + MvelRuleEngine (SafeExpressionEngine)"]
            AlertEval["AlertEvaluationService (stale guard + bad-quality hold)"]
            AlertDisp["AlertStorageDispatcher (scheduled drain 5s)"]
            DiskSpool["AlertDiskSpool"]
            InfluxAlert["InfluxDbAlertStorageService"]
            AlertBatch["BatchWriter (influx-alert-writer)"]
        end

        subgraph QueryDlq["Query, Export & DLQ"]
            CtrlTel["TelemetryController (/api/telemetry)"]
            CtrlAlert["AlertController (/api/alerts)"]
            CtrlSql["SqlQueryController (/api/sql/query)"]
            SqlSvc["SqlQueryService (single SELECT/WITH)"]
            CtrlDlq["DeadLetterController (/api/dlq)"]
            DlqSvc["DeadLetterService"]
            CsvSvc["CsvFilterService + CsvExportService"]
        end
    end

    subgraph Stores["Data Stores & Local Disk"]
        InfluxTelTbl[("InfluxDB 3 (:8181) device_telemetry")]
        InfluxAlertTbl[("InfluxDB 3 (:8181) asset_alerts")]
        PgOnboard[("PostgreSQL onboarded_devices / onboarded_monitors")]
        PgAlerts[("PostgreSQL alert_events / alert_outbox")]
        DiskRules["./alert-rules/*.csv"]
        DiskTemplates["./device-templates/*.json"]
        DiskRawDlq["./dead-letter/raw-mqtt.log"]
        DiskTelLp["./dead-letter/telemetry.lp"]
        DiskAlertSpool["./dead-letter/alerts-outbox.jsonl"]
        DiskAlertLp["./dead-letter/alerts.lp"]
    end

    KepGateway -->|MQTT publish QoS 1| Broker
    TwxRelay -->|MQTT publish QoS 1| Broker
    Broker -->|deliver + manual PUBACK| MqttSub

    MqttSub --> TelProc
    TelProc --> Parser
    TelProc --> SnapCache
    TelProc -->|stale/empty/invalid JSON| DiskRawDlq
    TelProc --> InfluxTel
    TelProc --> AlertEval
    Hydrator -->|startup hydrate| SnapCache
    InfluxTel --> TelBatch
    TelBatch -->|writePoints| InfluxTelTbl
    TelBatch -->|4xx rejected| DiskTelLp

    CtrlRule --> RuleSvc --> RuleStore
    RuleSvc --> Sandbox
    RuleStore <--> DiskRules
    AlertEval --> RuleSvc
    AlertEval --> Sandbox
    AlertEval --> AlertDisp
    AlertDisp --> PgAlerts
    AlertDisp <--> DiskSpool
    DiskSpool <--> DiskAlertSpool
    AlertDisp --> InfluxAlert
    InfluxAlert --> AlertBatch
    AlertBatch -->|writePoints| InfluxAlertTbl
    AlertBatch -->|4xx rejected| DiskAlertLp

    Clients --> CtrlConfig
    Clients --> CtrlOnboard
    Clients --> CtrlOpcUa
    Clients --> CtrlRule
    Clients --> CtrlTel
    Clients --> CtrlAlert
    Clients --> CtrlSql
    Clients --> CtrlDlq

    CtrlConfig --> CaffCache --> KepClient --> KepConfig
    CtrlOnboard --> OnboardSvc
    OnboardSvc --> DiskTemplates
    OnboardSvc --> KepClient
    OnboardSvc --> PgOnboard
    CtrlOpcUa --> OpcUaSvc --> KepOpcUa
    CtrlConfig --> OpcUaSvc

    CtrlTel --> InfluxTel
    CtrlTel --> CsvSvc
    CtrlAlert --> AlertDisp
    CtrlAlert --> CsvSvc
    CtrlSql --> SqlSvc
    SqlSvc -->|READ ONLY tx| PgAlerts
    SqlSvc -->|Arrow Flight SQL| InfluxTelTbl
    CtrlDlq --> DlqSvc
    DlqSvc --> DiskTelLp
    DlqSvc --> DiskAlertLp
    DlqSvc --> DiskRawDlq
    DlqSvc --> AlertDisp
```

---

## 2. Startup & State Hydration Flow

```mermaid
sequenceDiagram
    participant Boot as Spring Boot Lifecycle
    participant Rules as CsvAlertRuleStore
    participant Reg as DeviceRegistryCache
    participant Mqtt as MqttSubscriberService
    participant Hyd as DeviceSnapshotHydrator
    participant Snap as DeviceSnapshotCache
    participant Eval as AlertEvaluationService
    participant PG as PostgreSQL
    participant Influx as InfluxDB 3 (:8181)

    Note over Boot: @PostConstruct phase
    Boot->>Rules: init()
    Rules->>Rules: Scan ./alert-rules/*.csv & compile MVEL AST via SafeExpressionEngine
    Boot->>Mqtt: start() [async mqtt-connector thread]
    Mqtt->>Mqtt: Connect cleanSession=false, manualAcks=true, fixed clientId & subscribe

    Note over Boot: ApplicationReadyEvent phase
    Boot->>Reg: hydrateOnStartup()
    Reg->>PG: findAll() from onboarded_devices
    PG-->>Reg: RegisteredDeviceMeta (serial_number, device_type, expectedTagCount)
    Boot->>Hyd: hydrateOnStartup()
    Hyd->>PG: findAll() onboarded_devices
    loop Each onboarded device
        Hyd->>Influx: queryRecent(channel, device, range=-24h, limit=1)
        Influx-->>Hyd: Latest device_telemetry row
        Hyd->>Snap: hydrate(DeviceKey, tagValues, rowTime) [never overwrites newer live tags]
    end
    Boot->>Eval: hydrateActiveStatesOnStartup()
    Eval->>PG: findByStatusIn(OPEN, ACKNOWLEDGED) from alert_events
    PG-->>Eval: Active alerts -> populate stateTracker firing state
```

---

## 3. No-Data-Loss Telemetry Ingestion Pipeline

```mermaid
sequenceDiagram
    participant Edge as Kepware IoT Gateway / ThingWorx Relay
    participant Broker as Mosquitto Broker (QoS 1)
    participant Mqtt as MqttSubscriberService
    participant Proc as TelemetryProcessingService
    participant Parser as KepwarePayloadParser
    participant Snap as DeviceSnapshotCache
    participant Reg as DeviceRegistryCache
    participant Influx as InfluxDbTelemetryService
    participant Batch as BatchWriter (influx-batch-writer)
    participant RawDlq as ./dead-letter/raw-mqtt.log
    participant LpDlq as ./dead-letter/telemetry.lp
    participant DB as InfluxDB 3 (device_telemetry)
    participant Eval as AlertEvaluationService

    Edge->>Broker: MQTT PUBLISH (Kepware narrow or ThingWorx properties/tags)
    Broker->>Mqtt: messageArrived(topic, payload) [manualAcks=true]
    Mqtt->>Proc: processMessage(topic, mode, rawPayload, ack)
    Proc->>Parser: parse(rawPayload)

    alt Invalid JSON or empty tag readings
        Proc->>RawDlq: writeRawDeadLetter() append JSON line
        alt Disk write succeeds
            Proc->>Influx: writeSnapshots(mode, empty rows, ack)
            Influx->>Batch: Queue empty message (keeps ack arrival order)
        else UncheckedIOException on disk write
            Note over Proc,Mqtt: Skip writeSnapshots -> message is NEVER acked (broker redelivers)
        end
    else Valid readings parsed
        Proc->>Snap: mergeAndGetTransition(deviceKey, incoming, batchTs)
        Note over Snap: Newest-wins per-tag timestamp; q=false clears cached value & tracks bad_quality_tags
        alt transition.staleReplay() == true
            Proc->>Reg: Lookup RegisteredDeviceMeta
            Proc->>Influx: writeSnapshots(mode, incoming historical SnapshotRow, ack)
            Note over Proc: Skip snapshot cache overwrite & skip alert evaluation
        else Normal live reading
            Proc->>Reg: Lookup expectedTagCount & business tags
            alt requireCompleteSnapshot AND knownTags < expectedTags
                Proc->>Proc: skippedIncomplete++ (buffer in cache)
                Proc->>Influx: writeSnapshots(mode, empty rows, ack)
            else Snapshot complete (or completeness check disabled)
                Proc->>Influx: writeSnapshots(mode, full SnapshotRow + bad_quality_tags, ack)
                Proc->>Eval: evaluate(deviceKey, mode, currentTags, previousTags, ts, badTags) [fault-isolated]
            end
        end
    end

    Batch->>DB: writePoints(batch)
    alt Write succeeds
        DB-->>Batch: OK
        Batch->>Mqtt: ack.run() -> PUBACK
    else Transient error (5xx, network, 401/403/404/408/429)
        DB-->>Batch: Error
        Note over Batch: Retry same batch in-order (0.5s -> 30s backoff); full queue blocks MQTT thread
    else Non-retryable 4xx (type/schema conflict)
        DB-->>Batch: 4xx
        Batch->>LpDlq: Append Line Protocol
        alt DLQ write succeeds
            Batch->>Mqtt: ack.run() -> PUBACK
        else DLQ write fails
            Note over Batch: Throw & retry batch without ack
        end
    end
```

---

## 4. Real-Time Alert Evaluation & Two-Tier Durable Storage

```mermaid
sequenceDiagram
    participant Proc as TelemetryProcessingService
    participant Eval as AlertEvaluationService
    participant RuleSvc as AlertRuleService
    participant Engine as MvelRuleEngine (SafeExpressionEngine)
    participant Disp as AlertStorageDispatcher
    participant PG as PostgreSQL (alert_events / alert_outbox)
    participant Spool as AlertDiskSpool (alerts-outbox.jsonl)
    participant InfluxSvc as InfluxDbAlertStorageService
    participant AlertBatch as BatchWriter (influx-alert-writer)
    participant AlertLp as ./dead-letter/alerts.lp
    participant InfluxDB as InfluxDB 3 (asset_alerts)

    Proc->>Eval: evaluate(deviceKey, mode, current, previous, ts, badQualityTags)
    Eval->>RuleSvc: getEnabledRulesForAsset(channel, device)
    loop Each enabled rule
        Eval->>Engine: evaluate(compiledRule, current, previous, metadata)
        alt state.isStale(eventTime) == true
            Eval->>Eval: skippedStaleEvaluations++ (skip out-of-order replay)
        else matched == true AND (new firing OR cooldown elapsed)
            Eval->>Disp: recordTriggeredAlert(rule, mode, renderedMsg, snapshot, ts)
            Disp->>PG: INSERT alert_events (uq_alert_events_rule_asset_time)
            alt Duplicate key (DataIntegrityViolationException)
                Note over Disp: Idempotent replay -> skip both PostgreSQL & InfluxDB sinks
            else PG write fails (outage)
                Disp->>Spool: append PendingAlertOp(TRIGGER)
            end
            Disp->>InfluxSvc: writeAlert(AlertPointPayload OPEN)
            InfluxSvc->>AlertBatch: add(Point)
        else matched == false AND badQualityTags non-empty
            Note over Eval: Hold current firing state (do not auto-resolve)
        else matched == false AND rule.autoResolve == true AND firing
            Eval->>Disp: recordResolvedAlert(rule, mode, snapshot, ts)
            Disp->>PG: UPDATE OPEN/ACKNOWLEDGED -> RESOLVED
            opt PG resolve fails
                Disp->>Spool: append PendingAlertOp(RESOLVE)
            end
            Disp->>InfluxSvc: writeAlert(AlertPointPayload RESOLVED)
            InfluxSvc->>AlertBatch: add(Point)
        end
    end

    loop Scheduled every 5s (@Scheduled drainPendingAlerts)
        Disp->>Spool: readAll()
        Disp->>PG: Apply pending ops to alert_events (duplicates treated as done)
        opt Apply fails while outbox table reachable
            Disp->>PG: Save to alert_outbox (exponential backoff 5s -> 60s)
        end
        Disp->>Spool: replaceAll(remaining un-drained ops)
        Disp->>PG: Query alert_outbox WHERE status='PENDING' AND next_retry_at <= now()
        Disp->>PG: Apply & mark COMPLETED (or bump attempts + next_retry_at)
    end

    AlertBatch->>InfluxDB: writePoints(batch)
    alt Transient error
        Note over AlertBatch: Retry in-order (0.5s -> 30s)
    else Non-retryable 4xx
        AlertBatch->>AlertLp: Append Line Protocol
    end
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
