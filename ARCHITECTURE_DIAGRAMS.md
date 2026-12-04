# System Sequence Diagrams (Kepware Integration Architecture — All 15 Requirements)

Sequence diagrams matching the implemented Spring Boot architecture across **Kepware Config API CRUD**, **Caffeine Caching & Retries**, **OPC-UA (Eclipse Milo)**, **MQTT + Snapshot Cache + InfluxDB 3 Core**, **MVEL Alert Rules & Dual Storage**, **Dynamic CSV Filtering**, and **Correlation ID / Error Handling**.

> Original 2×3 Config + Telemetry overview SVG: [docs/sequence-diagrams.svg](docs/sequence-diagrams.svg)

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

## 7. OPC-UA DIRECT TAG READ / WRITE

```mermaid
sequenceDiagram
    participant Caller
    participant Controller as OpcUaController
    participant OpcUa as OpcUaClientService
    participant Server as KEPServerEX OPC-UA (:49320)

    Caller->>Controller: GET /api/opcua/tags, POST /tags/read, or POST /tags/write
    Controller->>OpcUa: readTag(...) / readTags(...) / writeTag(...)
    alt Not yet connected (lazy connect)
        OpcUa->>Server: Discover endpoints & create session (ANONYMOUS or USERNAME)
        Server-->>OpcUa: Connected OpcUaClient
    end
    alt Read or Batch Read
        OpcUa->>Server: readValue / readValues(TimestampsToReturn.Both, nodeIds)
        Server-->>OpcUa: DataValue(s) + StatusCode
    else Typed Write
        OpcUa->>Server: Read AttributeId.DataType (cached per nodeId)
        Server-->>OpcUa: OpcUaDataType (e.g. UInt16, Float, Boolean)
        Note over OpcUa: toVariant(rawValue, targetType) coerces JSON value
        OpcUa->>Server: writeValues(nodeId, DataValue.valueOnly(variant))
        Server-->>OpcUa: StatusCode (Good / Bad_*)
    end
    OpcUa-->>Controller: OpcUaTagReadResponse / OpcUaTagWriteResponse
    Controller-->>Caller: 200 OK (or 503 OPCUA_READ_FAILED / OPCUA_WRITE_FAILED)
```

---

## 8. ASSET RUNTIME ENABLE / DISABLE VIA OPC-UA

```mermaid
sequenceDiagram
    participant Caller
    participant Controller as AssetController
    participant OpcUa as OpcUaClientService
    participant Server as KEPServerEX OPC-UA (:49320)

    Caller->>Controller: GET /status, PUT /enable, or PUT /disable (/api/assets/{assetName}?channelName=...)
    Controller->>OpcUa: getAssetStatus(...) or setAssetEnabled(..., true/false)
    Note over OpcUa: Build system NodeId for {channel}.{asset}._System._Enabled (namespace 2)
    alt Status check
        OpcUa->>Server: readValue(enabledNodeId)
        Server-->>OpcUa: Boolean value + StatusCode
    else Enable / Disable
        OpcUa->>Server: writeValues(enabledNodeId, Variant(Boolean))
        Server-->>OpcUa: StatusCode (Good / Bad_*)
    end
    OpcUa-->>Controller: AssetStatusResponse(channelName, assetName, nodeId, enabled, status, good)
    Controller-->>Caller: 200 OK + AssetStatusResponse
```

---

## 9. LOCAL METADATA CACHING & RETRY MECHANISM 
```mermaid
sequenceDiagram
    participant Caller
    participant Controller
    participant Cache as Caffeine Cache (Spring Cache)
    participant Service as Kepware Config Service
    participant Client as KepwareClient (RetryTemplate)
    participant Kepware as Kepware Config API (:57512)

    alt Read Metadata (channels, devices, tagGroups, signals, iotAgents, iotItems)
        Caller->>Controller: GET /api/...
        Controller->>Cache: @Cacheable lookup (TTL=60s, maxSize=500)
        alt Cache Hit
            Cache-->>Controller: Cached metadata
        else Cache Miss
            Cache->>Service: Invoke service method
            Service->>Client: get() / list()
            loop RetryTemplate (max 3 attempts, 300ms x 2.0 backoff)
                Client->>Kepware: HTTP GET
                alt Transient 5xx or ResourceAccessException
                    Kepware-->>Client: 5xx / socket drop -> retry after backoff
                else 4xx Client Error
                    Kepware-->>Client: 4xx -> fail immediately (no retry)
                else 200 OK
                    Kepware-->>Client: JSON payload
                end
            end
            Client-->>Service: Payload
            Service-->>Cache: Store in cache
            Cache-->>Controller: Metadata
        end
        Controller-->>Caller: 200 OK
    else Mutate Metadata or Flush Cache (/api/cache)
        Caller->>Controller: POST / PUT / DELETE /api/... or DELETE /api/cache[/{cacheName}]
        Controller->>Service: Mutate resource (writes verify state on socket drops)
        Service->>Cache: @CacheEvict (cascade evict child caches) or CacheController.evict*
        Cache-->>Controller: Evicted
        Controller-->>Caller: 200 / 201 / 204
    end
```

---

## 10. CORRELATION ID LOGGING & UNIFIED ERROR HANDLING 

```mermaid
sequenceDiagram
    participant Caller
    participant Filter as CorrelationIdFilter
    participant MDC as SLF4J MDC + Console/ECS JSON Logs
    participant Controller
    participant Advice as GlobalExceptionHandler

    Caller->>Filter: HTTP Request (optional X-Correlation-Id header)
    Note over Filter: Use incoming X-Correlation-Id or generate UUID
    Filter->>MDC: MDC.put("correlationId", id)
    Filter->>Caller: Set response header X-Correlation-Id
    Filter->>Controller: chain.doFilter(request, response)
    alt Exception thrown (Validation, 4xx/5xx Kepware, OPC-UA, AlertRule, IllegalArgument)
        Controller-->>Advice: Exception
        Note over Advice: Map to HTTP status + errorCode + details + MDC correlationId
        Advice->>MDC: Structured log (plain pattern or json-logs ECS profile)
        Advice-->>Caller: ApiError JSON (timestamp, status, errorCode, message, path, correlationId, details)
    else Success
        Controller-->>Caller: Normal HTTP Response
    end
    Filter->>MDC: finally -> MDC.remove("correlationId")
```

---

## 11. ALERT RULE CSV FOLDER STORAGE, REST CRUD, VALIDATION & MVEL CACHE

```mermaid
sequenceDiagram
    participant Caller
    participant Controller as AlertRuleController
    participant RuleSvc as AlertRuleService
    participant Builder as RuleExpressionBuilder
    participant Engine as MvelRuleEngine (Sandbox + Compiler)
    participant Store as CsvAlertRuleStore (In-Memory Cache)
    participant CSV as CSV Folder (alerts.rules.directory)

    alt Startup (@PostConstruct), Scheduled Poll (5s), or POST /api/alert-rules/reload
        Note over Store,CSV: Discover always-on *.csv files & check (path, size, mtime) fingerprint
        Store->>CSV: Read UTF-8 RFC 4180 CSV rows via CsvCodec
        loop Each CSV row (fault-isolated per row)
            opt ruleType == STRUCTURED
                Store->>Builder: build(ConditionGroup from condition_group_json)
                Builder-->>Store: TranspiledExpression(mvelExpression, referencedSignals)
            end
            Store->>Engine: compile(mvelExpression)
            Engine-->>Store: CompiledRule
        end
        Store->>Store: Atomically swap immutable RuleCacheSnapshot (byId, enabledByAsset)
        Note over Store: Publish AlertRuleChangedEvent on changes/removals
    else REST CRUD / Validate / Dry-Run (/api/alert-rules)
        Caller->>Controller: POST / PUT / PATCH / DELETE / GET /validate / /{id}/evaluate
        Controller->>RuleSvc: createRule / updateRule / setRuleEnabled / deleteRule / get / list / validate / evaluate
        opt Create, Update, Validate, or STRUCTURED
            opt ruleType == STRUCTURED
                RuleSvc->>Builder: build(ConditionGroup tree)
                Builder-->>RuleSvc: TranspiledExpression(mvelExpression, referencedSignals)
            end
            RuleSvc->>Engine: compile(mvelExpression)
            Note over Engine: Strip literals, block unsafe classes/loops/assignments, compile AST
            Engine-->>RuleSvc: CompiledRule
        end
        alt Persist Mutation (create / update / enable / disable / delete)
            RuleSvc->>Store: create / update / setEnabled / delete
            Store->>CSV: Atomic temp-file write + move to owning CSV (default: alert-rules.csv)
            Store->>Store: Swap RuleCacheSnapshot, refresh fingerprint & publish AlertRuleChangedEvent
            Store-->>RuleSvc: Updated AlertRule
            RuleSvc-->>Controller: AlertRuleResponse (201 / 200 / 204)
        else Read, Cache Status, Validate, or Dry-Run Evaluate
            RuleSvc-->>Controller: AlertRuleResponse(s) / CacheStatus / RuleValidateResponse / RuleEvaluateResponse
        end
        Controller-->>Caller: JSON Response (or 400 UNSAFE_MVEL_EXPRESSION / 409 CONFLICT / 404 NOT_FOUND)
    end
```

---

## 12. REAL-TIME MVEL ALERT EVALUATION & DUAL STORAGE

```mermaid
sequenceDiagram
    participant MQTT as TelemetryProcessingService
    participant Snap as DeviceSnapshotCache
    participant Eval as AlertEvaluationService
    participant Engine as MvelRuleEngine
    participant Disp as AlertStorageDispatcher
    participant PG as PostgreSQL (alert_events)
    participant Influx as InfluxDB 3 Core (asset_alerts)

    MQTT->>Snap: mergeAndGetTransition(deviceKey, incoming, ts)
    Snap-->>MQTT: MergeResult(currentTags, previousTags)
    MQTT->>Eval: evaluate(deviceKey, mode, currentTags, previousTags, ts) [fault-isolated]
    Eval->>Eval: Load enabled rules for (channel, asset) from in-memory CsvAlertRuleStore via AlertRuleService
    loop Each enabled rule
        Eval->>Engine: evaluate(compiledRule, currentTags, previousTags, metadata + helpers)
        Engine-->>Eval: boolean matched
        alt matched == true AND (new firing OR cooldownSeconds elapsed)
            Eval->>Engine: renderMessage(template, ruleName, channel, asset, currentTags)
            Eval->>Disp: recordTriggeredAlert(rule, publishMode, message, snapshot, ts)
            opt alerts.storage.postgres-alerts-enabled = true
                Disp->>PG: INSERT AlertEventEntity (status = OPEN)
            end
            opt alerts.storage.influxdb-alerts-enabled = true
                Disp->>Influx: writePoint(asset_alerts, tags + fields, status = OPEN, ts)
            end
        else matched == false AND rule.autoResolve == true AND previously firing
            Eval->>Disp: recordResolvedAlert(rule, publishMode, snapshot, ts)
            opt postgres-alerts-enabled = true
                Disp->>PG: UPDATE active OPEN/ACKNOWLEDGED -> RESOLVED (resolvedAt = ts)
            end
            opt influxdb-alerts-enabled = true
                Disp->>Influx: writePoint(asset_alerts, status = RESOLVED, ts)
            end
        end
    end
    Note over PG,Influx: Operators inspect/acknowledge/resolve via GET/PUT /api/alerts (PostgreSQL) & /api/alerts/timeseries
```

---

## 13. DYNAMIC PER-FILE CSV FILTERING VIA MVEL

```mermaid
sequenceDiagram
    participant Caller
    participant Controller as TelemetryController
    participant RuleSvc as AlertRuleService
    participant InfluxSvc as InfluxDbTelemetryService
    participant FilterSvc as CsvFilterService
    participant Engine as MvelRuleEngine

    alt Mode A: Query InfluxDB 3 + Filter (GET /export/csv?expression=... or POST /export/csv/filtered)
        Caller->>Controller: Request with filter (expression | conditionGroup | ruleId) + time window
        Controller->>RuleSvc: resolveDynamicExpression(expression, conditionGroup, ruleId)
        RuleSvc-->>Controller: Resolved MVEL expression
        Controller->>InfluxSvc: queryForExport(channel, device, mode, range/start/stop, limit)
        InfluxSvc-->>Controller: Raw telemetry rows
        Controller->>FilterSvc: filterRows(rows, resolvedExpr)
        FilterSvc->>Engine: compile(resolvedExpr) + evaluate per row (with tags + prev)
        FilterSvc-->>Controller: Matched rows
        Controller-->>Caller: 200 OK (text/csv *_filtered.csv + X-Total-Rows / X-Matched-Rows)
    else Mode B: Upload CSV File + Filter (POST /api/telemetry/filter/csv)
        Caller->>Controller: Multipart CSV file + per-file filter (expression | conditionGroupJson | ruleId)
        Controller->>RuleSvc: resolveDynamicExpression(...)
        RuleSvc-->>Controller: Resolved MVEL expression
        Controller->>FilterSvc: filterCsv(reader, writer, resolvedExpr)
        FilterSvc->>Engine: compile(resolvedExpr)
        loop Each RFC-4180 CSV row
            Note over FilterSvc: Coerce numeric/boolean strings so > and < compare numerically
            FilterSvc->>Engine: evaluate(compiled, rowVars, prevRowVars, metadata)
            alt matched == true
                FilterSvc->>FilterSvc: Write original row to output CSV writer
            end
        end
        FilterSvc-->>Controller: FilterResult(totalRows, matchedRows)
        Controller-->>Caller: 200 OK (New filtered text/csv file + X-Total-Rows / X-Matched-Rows)
    end
```

---
