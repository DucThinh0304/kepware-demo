---
name: kepware-naming-and-provisioning
description: >-
  Reference and workflow guide for Kepware naming conventions, identifier sanitization,
  zero-config CSV/JSON device onboarding, device templates, IoT Gateway provisioning,
  Kepware Configuration API client behavior, and OPC-UA reads/writes. Use whenever
  working on channels, devices/assets, tag groups/signals, onboarding, templates,
  MQTT clients/IoT items, KepwareClient, OpcUaClientService, or customer-flows.http / test.http.
---

# Kepware Naming, Onboarding & Provisioning

Use this reference before reading source files when changing or debugging Kepware objects, onboarding, gateway provisioning, or OPC-UA control.

## 1. Kepware Naming & Sanitization Standard

### 1:1 Onboarding Hierarchy

```text
<Channel>.<Device>.<TagGroup>.<Tag>
e.g. SN-CNC-001.CNC_Mill_A.Monitored.spindle_speed
```

| Concept (Our API / Kepware) | Source / Rule | Example | Notes |
|---|---|---|---|
| **Channel** (`kepware_channel`) | Sanitized `serial_number` | `SN-PUMP-001` | Strict **1:1 channel-to-device** mapping (`unique` in DB and per import batch). Immutable after creation. Fallback prefix: `CH`. |
| **Device / Asset** (`kepware_device`, `assetName`) | Sanitized `device_name` | `"Cooling Pump Line 1"` -> `Cooling_Pump_Line_1` | Immutable in Kepware after creation (re-onboarding updates display `device_name` metadata only). Fallback prefix: `<channel>`. |
| **Tag Group / Signal Group** (`kepware_tag_group`) | Template `defaultTagGroup` or `onboarding.default-tag-group` | `Monitored` | Default is `"Monitored"`. Manually created Kepware devices may use nested groups (`Ch.Dev.Group.Sub.Tag`). |
| **Tag / Signal** (`kepware_tag_name`) | Sanitized template `tagName` (or metric key) | `temperature`, `spindle_speed`, `running_status` | Lowercase `snake_case` in built-in templates. Fallback prefix: `Tag`. |
| **Device Address / ID** | `device_address` CSV/JSON field | `"1"` (Simulator default) | Modbus example: `<192.168.1.10>.1`. Always `"1"` for 1:1 Simulator channels. |

### Sanitization Rules (`DeviceTemplateCatalog.sanitizeKepwareIdentifier`)

- Allowed characters: `[A-Za-z0-9_-]` only (**no dots `.` or spaces**).
- Disallowed character runs become `_`; consecutive `_` collapse to one; trailing `_` are stripped (preserving internal ones).
- **Leading `_` or `-` is forbidden** (Kepware reserves leading `_` for system tags such as `_System._Enabled`). A leading `_` or `-` is replaced with `<prefix>_` (`CH_`, `<channel>_`, or `Tag_`).
- **DB column limits** (`onboarded_devices`): `120` chars for `serial_number`, `kepware_channel`, `device_type`, `kepware_tag_group`, `kepware_mqtt_agent`; `150` chars for `device_name`, `kepware_device`, `device_address`, `kepware_driver`.

### Cross-System Path Derivations

- **Full server tag**: `Channel.Device[.Group...].Tag`.
- **IoT item name** (`IotGatewayService.iotItemName`): server tag with `.` replaced by `_`, stripping any leading `_` (e.g., `SN-PUMP-001_Cooling_Pump_Line_1_Monitored_pressure`).
- **OPC-UA nodeId**: `ns=2;s=<Channel>.<Device>.<Group>.<Tag>`; asset enable/disable uses `ns=2;s=<Channel>.<Device>._System._Enabled`.
- **MQTT parser** (`KepwarePayloadParser`): splits incoming `id` on `.`; `parts[0]` = `channel`, `parts[1]` = `device`, `parts[last]` = bare `tagName` (tag group segments are dropped in InfluxDB fields and alert rules).

## 2. Device Onboarding & Templates

- **Endpoints** (`OnboardingController`):
  - `POST /api/onboarding/import?dryRun=true|false` (CSV multipart `file` or JSON batch)
  - `POST /api/onboarding/devices?dryRun=true|false` (single JSON device)
  - `GET /api/onboarding/devices`, `GET /api/onboarding/devices/{serialNumber}`
  - `GET /api/onboarding/templates`, `PUT /api/onboarding/templates/{deviceType}`
- **CSV headers & aliases** (`OnboardingCsvParser`):
  - `device_type` (`type`, `assettype`) — required
  - `serial_number` (`serial`, `sn`) — required
  - `device_name` (`name`, `assetname`) — required
  - `monitors` (`monitor`, `metrics`, `metric`, `signals`, `signal`, `watch`, `monitoredmetrics`) — `;`, `|`, or `,` separated; `ALL`, `*`, or blank selects all template metrics. Repeated rows with the same `serial_number` merge monitors (must not conflict on `device_type`, `device_address`, or `publish_mode`).
  - `device_address` (`ipaddress`, `ip`, `endpoint`, `deviceid`) — conditional
  - `publish_mode` (`mode`) — `CYCLE` or `ON_CHANGE`
- **Built-in templates** (`src/main/resources/device-templates/default-templates.json`):
  - `Pump`, `CNC_Machine`, `Motor`, `Power_Meter`, `Environmental_Sensor` (all `Simulator`, `requiresDeviceAddress=false`), and `Modbus_Pump` (`Modbus TCP/IP Ethernet`, `requiresDeviceAddress=true`).
  - External overrides load from `onboarding.templates-directory` (`./device-templates/*.json`) or `PUT /api/onboarding/templates/{deviceType}`.
- **Simulator fallback** (`onboarding.allow-simulator-fallback=true`): unknown `device_type` (cannot use `ALL`) or unknown metrics on a `Simulator` template get sequential Simulator addresses `R0`, `R1`, ... (`dataType=8`, `readWriteAccess=1`).
- **Completeness & enrichment** (`DeviceRegistryCache`): hydrated from Postgres on `ApplicationReadyEvent` and updated on onboarding. Overrides `telemetry.expected-tags-per-device` (default `10`) with `Math.max(1, enabledMonitors)` and enriches InfluxDB points with `serial_number`, `device_type`, and original `device_name`. Non-onboarded devices wait for `10` tags before writing (`skippedIncomplete` counter).

## 3. IoT Gateway Provisioning & MQTT Agents

- **Onboarding shared agents** (`OnboardingProperties`):
  - `AutoMqttCycle`: `CYCLE`, `PublishFormat.WIDE` (`1`), topic `kepware/cycle`, QoS `1`, rate `1000` ms.
  - `AutoMqttOnChange`: `ON_CHANGE`, `PublishFormat.NARROW` (`0`), topic `kepware/onchange`, QoS `1`, rate `1000` ms.
- **Custom gateway provisioning** (`POST /api/iot-gateway/provision?dryRun=true|false`, `GatewayProvisioningService`):
  - `devices`: accepts an onboarded `serial_number` (case-insensitive) or `"Channel.Device"`; recursively walks device root tags and nested `tag_groups`.
  - `tags`: full paths `Channel.Device[.Group...].Tag` (`split("\\.").length >= 3`).
  - Always publishes to `kepware/cycle` or `kepware/onchange` for its `publishMode` so the app ingests it; idempotent with per-entry errors collected rather than aborting the batch.

## 4. Kepware Config API (`KepwareClient`) & Cache Quirks

- All objects use `"common.ALLTYPES_NAME"` and `"common.ALLTYPES_DESCRIPTION"`.
- `KepwareClient.update` reads the target object first to inject `"PROJECT_ID"` (required by Kepware PUT).
- Retries only transient socket drops / timeouts / `5xx` (never `4xx`). On socket drop during `POST`/`PUT`/`DELETE`, `KepwareClient` performs a follow-up `GET` check because Kepware can apply a mutation before closing the connection.
- Idempotent "already exists" detection treats HTTP `409` or `400` containing `already exists`, `not unique`, or `duplicate` as already present.
- Caffeine caches (`CacheConfig`) auto-evict down the hierarchy: `channels` -> `devices`/`tagGroups`/`signals`; `devices` -> `tagGroups`/`signals`; `tagGroups` -> `signals`; `iotAgents` -> `iotItems`.

## 5. OPC-UA Control (`OpcUaClientService`)

- Namespace index `2` (`opcua.namespace-index`). Accepts `nodeId` (`ns=2;s=...`) or `(channel, device, tag="Group.Tag")`.
- Simulator registers (`B0001`, `K0001`, etc.) and real PLC addresses are writable (data type auto-resolved via OPC-UA attribute read when omitted); Simulator generator functions (`RAMP()`, `SINE()`, `RANDOM()`) are read-only.
- Asset enable/disable (`PUT /api/assets/{assetName}/enable|disable`, `GET /status`) reads/writes `ns=2;s=<Channel>.<Device>._System._Enabled`.

## 6. Canonical Files & Verification

- Naming & onboarding: `src/main/java/com/fpt/kepware/service/onboarding/DeviceTemplateCatalog.java`, `DeviceOnboardingService.java`, `OnboardingCsvParser.java`, `DeviceRegistryCache.java`, `src/main/java/com/fpt/kepware/config/OnboardingProperties.java`, `src/main/resources/device-templates/default-templates.json`
- Gateway & Kepware API: `src/main/java/com/fpt/kepware/service/GatewayProvisioningService.java`, `IotGatewayService.java`, `KepwareClient.java`, `ChannelService.java`, `DeviceService.java`, `SignalService.java`
- OPC-UA: `src/main/java/com/fpt/kepware/service/OpcUaClientService.java`
- Run targeted tests:
  ```powershell
  .\mvnw.cmd test -Dtest=DeviceOnboardingServiceTest,DeviceTemplateCatalogTest,OnboardingCsvParserTest,CustomerFlowsTest,KepwareClientTest,KepwareConfigServicesTest,OpcUaClientServiceTest
  ```
