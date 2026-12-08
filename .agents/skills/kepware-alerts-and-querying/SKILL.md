---
name: kepware-alerts-and-querying
description: >-
  Reference and workflow guide for alert rules (STRUCTURED and MVEL), the SafeExpressionEngine
  AST sandbox, CSV rule storage/reload/optimistic locking, alert evaluation/events,
  InfluxDB 3 telemetry queries, CSV export/filtering (tags=, expression=), and hand-written
  SQL (POST /api/sql/query). Use whenever working on alert rules, alerts, SafeExpressionEngine,
  MvelRuleEngine, CsvAlertRuleStore, CsvFilterService, CsvExportService, InfluxDB queries, or SqlQueryService.
---

# Alert Rules, Expression Sandbox & Telemetry Querying

Use this reference before reading source files when changing or debugging alert rules, expressions, telemetry queries, CSV exports, or hand-written SQL.

## 1. Alert Rule Scoping & Types

- A rule watches one device (`channelName` + `assetName`):
  - `channelName` = Kepware channel (`serial_number` for onboarded devices).
  - `assetName` = Kepware device name (sanitized `device_name`, e.g. `Cooling_Pump_Line_1`).
  - `signalName` = bare last segment of the tag path (`temperature`, `spindle_speed`, etc.; tag group prefixes are dropped by `KepwarePayloadParser`).
- **`STRUCTURED` rules** (`ConditionGroup` + `SignalCondition`):
  - `ConditionOperator`: `GT`, `GTE`, `LT`, `LTE`, `EQ`, `NEQ`, `BETWEEN`, `OUT_OF_RANGE`, `IN`, `CONTAINS`.
  - Nestable `AND` / `OR` groups, converted to a sandboxed expression by `RuleExpressionBuilder`.
- **`MVEL` rules & CSV filters**:
  - Compiled by `MvelRuleEngine` using `SafeExpressionEngine` (never unrestricted MVEL).
  - Message placeholders: `${asset}`, `${channel}`, `${rule}`, or `${<signalName>}`.

## 2. Expression Sandbox (`SafeExpressionEngine`)

- Reflection-free closed AST (`MAX_AST_DEPTH = 64`, `MAX_EXPRESSION_LENGTH = 4096`).
- **Variables**:
  - Direct signal names (`temperature > 85.0`) plus map lookups `signals['...']` and `prev['...']` (for delta checks).
  - Context metadata: `channel`, `asset`, `device`, `publishMode`, `timestamp`, `rowIndex`.
- **Allowed math functions** (`MvelMathHelpers`): `abs`, `min`, `max`, `round`, `floor`, `ceil`, `sqrt`, `pow`, `avg`, `coalesce`.
- **Allowed string methods**: `toString()`, `contains(1)`, `startsWith(1)`, `endsWith(1)`, `toLowerCase()`, `toUpperCase()`, `trim()`, `length()`, `isEmpty()`.
- **Forbidden**: `.class` or arbitrary property traversal, reflection, loops, assignments, comments, `.matches(...)` regex, `new`, `import`, or JVM classes (`Runtime`, `System`, `File`, etc.).
- Missing signals evaluate gracefully to `false` rather than failing the pipeline.

## 3. CSV Rule Storage, Reload & Concurrency (`CsvAlertRuleStore`)

- Rules live as CSV files in `alerts.rules.directory` (`./alert-rules`), default file `alert-rules.csv` (sample schema in `alert-rules/sample-rules.csv`).
- **API owns the files**: `alerts.rules.auto-reload-enabled` is `false`. Hand edits on disk are ignored until `POST /api/alert-rules/reload` is called (broken rows are reported in `errors` and skipped).
- **Optimistic locking**: `PUT /api/alert-rules/{id}` accepts optional `expectedUpdatedAt`; if someone else saved the rule first, it returns HTTP `409` (`ALERT_RULE_CONFLICT`) without overwriting.
- REST mutations write atomically back to CSV, update the immutable `RuleCacheSnapshot`, and evict the compiled AST cache entry in `MvelRuleEngine`.

## 4. Alert Evaluation & Dual Storage

- `AlertEvaluationService` evaluates enabled rules per `(ruleId, channel, asset)`:
  - Hydrates firing `OPEN` / `ACKNOWLEDGED` states from PostgreSQL on `ApplicationReadyEvent`.
  - Edge-triggered with `cooldownSeconds` re-alerting and `autoResolve` recovery.
  - **Bad-quality hold**: when any tag on the device has `"q": false` (`badQualityTags` non-empty), non-matching rules hold their current state instead of auto-resolving.
- **Dual storage** (`AlertStorageDispatcher`):
  - PostgreSQL `alert_events` with unique key `uq_alert_events_rule_asset_time` on `(rule, channel, asset, triggered_at)` (replayed alerts are deduplicated).
  - InfluxDB 3 `asset_alerts` table.

## 5. Telemetry Querying, CSV Export & Hand-Written SQL

### InfluxDB 3 Wide Table (`device_telemetry`)

- Tags: `channel`, `device`, `publish_mode`, plus enriched onboarding metadata `serial_number`, `device_type`, `device_name`.
- Fields: bare tag names (`KepwarePayloadParser` normalizes all numbers to `double` to prevent int-vs-float schema conflicts) + optional `bad_quality_tags` (comma-separated when any tag has bad quality).
- `InfluxDbTelemetryService` input guards: `SAFE_IDENTIFIER = ^[A-Za-z0-9_.-]+$`, `SAFE_TAG_VALUE = ^[A-Za-z0-9_. -]+$`, `SAFE_RANGE = ^-(\d+)([smhdw])$`. Query limits: `queryRecent` max `500`, `queryForExport` max `100_000`.

### CSV Export & Filtering

- Endpoints: `GET /api/telemetry/export/csv`, `GET /api/onboarding/devices/{serialNumber}/export/csv`, `POST /api/telemetry/export/csv/filtered`, `POST /api/telemetry/filter/csv`.
- **Export by tag (`tags=`)**: `CsvExportService.selectTags` runs **after** MVEL `expression=` filtering; keeps identity columns (`time`, `channel`, `device`, `publish_mode`, `serial_number`, `device_type`, `device_name`, `bad_quality_tags`) plus chosen tags, and drops rows where none of the chosen tags has a value.

### Hand-Written SQL (`POST /api/sql/query`, `SqlQueryService`)

- Body: `{ "database": "influx" | "postgres", "sql": "...", "limit": 1..10000 }` (default `limit` = `1000`, max `10_000`).
- Response format via `Accept`: `application/json` (default) or `text/csv`.
- **Read-only guard**: `SqlQueryService.requireSingleSelect` allows one `SELECT` or `WITH` statement only (trailing `;` stripped, internal `;` rejected). Postgres queries execute inside `SET TRANSACTION READ ONLY` with `SET LOCAL statement_timeout = 10000`.

## 6. Canonical Files & Verification

- Alerts & expressions: `src/main/java/com/fpt/kepware/service/alert/SafeExpressionEngine.java`, `MvelRuleEngine.java`, `RuleExpressionBuilder.java`, `CsvAlertRuleStore.java`, `AlertEvaluationService.java`, `AlertStorageDispatcher.java`, `CsvFilterService.java`
- Telemetry & SQL: `src/main/java/com/fpt/kepware/service/InfluxDbTelemetryService.java`, `CsvExportService.java`, `SqlQueryService.java`, `KepwarePayloadParser.java`, `TelemetryProcessingService.java`
- Run targeted tests:
  ```powershell
  .\mvnw.cmd test -Dtest=MvelRuleEngineTest,RuleExpressionBuilderTest,CsvAlertRuleStoreTest,AlertEvaluationAndStorageTest,AlertStorageDispatcherTest,CsvFilterServiceTest,CsvExportServiceTest,CustomerFlowsTest
  ```
