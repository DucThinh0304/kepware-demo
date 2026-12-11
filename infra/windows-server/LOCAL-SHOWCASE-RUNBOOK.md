# Option 3 Local Showcase Runbook (2 Separate Services)

Run the full no-data-loss showcase locally using **two completely separate Spring Boot services** and **two isolated PostgreSQL databases** (no Spring profiles, no ThingWorx license, no Windows Firewall/Service edits).

```text
Kepware 7 (:49320 OPC-UA)
   │
   ▼
Service 2: edge-relay/ (:8081, own pom.xml, DB: relay_db)
   │  Polls OPC-UA -> stages 7-30d in relay_db -> QoS 1 MQTT + 25s overlap replay
   ▼
Local Mosquitto (:1883)
   │
   ▼
Service 1: kepware/ (:8080, DB: kepware_alerts)
   ├── Telemetry -> InfluxDB 3 (:8181) + scheduled CYCLE gap backfill via :8081 REST
   ├── Alerts -> PostgreSQL + disk spool + External Mosquitto (:1884 WAN simulator)
   └── Device Onboarding -> syncs devices to edge-relay (:8081/api/relay/devices)
```

## 1. Prerequisites
- **Kepware Server 7 (Free Trial):** Restart Runtime Service before your demo to reset the 2-hour timer; keep **Project -> Properties -> ThingWorx -> Enable = `No`**.
- **PostgreSQL (`127.0.0.1:5432`):** Ensure both `kepware_alerts` and `relay_db` databases exist (`CREATE DATABASE relay_db;`).
- **InfluxDB 3 Core** (`127.0.0.1:8181`, `kepware_telemetry`).
- **Local Mosquitto (`1883`)** and **External Simulator Mosquitto (`1884`)**: Review [mosquitto-local.conf](mosquitto-local.conf) and [mosquitto-external-sim.conf](mosquitto-external-sim.conf), setting `persistence_location` to your approved existing Mosquitto data directory.

## 2. Start the Two Independent Services (2 Terminals)

**Terminal 1 — Service 2: Standalone Edge Relay (`./edge-relay`, port `8081`):**
```powershell
cd edge-relay
.\mvnw.cmd spring-boot:run
```

**Terminal 2 — Service 1: Main Kepware Backend (`./`, port `8080`):**
```powershell
$env:MQTT_EXTERNAL_ENABLED = "true"
.\mvnw.cmd spring-boot:run "-Dspring-boot.run.profiles=local"
```
*(In `application-local.yml`, `upstream-relay.enabled=true` automatically skips creating Kepware IoT Gateway MQTT agents during onboarding and syncs devices to `http://127.0.0.1:8081/api/relay/devices` instead—so there are zero duplicate streams.)*

## 3. Quick Health Check
```powershell
Invoke-RestMethod http://localhost:8080/api/durability/health | ConvertTo-Json -Depth 4
Invoke-RestMethod http://localhost:8081/api/relay/health | ConvertTo-Json -Depth 4
```

## 4. Live Fault-Injection Showcase Scenarios
- **Broker Clean Stop / Hard Kill (`P1`, `C1`):** Stop or `taskkill /F` Local Mosquitto (`1883`) for 60–120s. Observe `pendingBacklog` rise on `:8081/api/relay/health`; restart Mosquitto and verify `overlapReplays` increments (`25s` overlap) and InfluxDB has `0` gaps.
- **Kill Edge Relay Service (`P2`):** `Ctrl+C` or `taskkill /F` Terminal 1 (`edge-relay`, `:8081`) for 60s without touching `:8080`, restart it, and verify recovery + `POST http://localhost:8080/api/durability/gap-check?lookbackMinutes=15&backfill=true`.
- **Kill Main App / Stop InfluxDB (`P3`, `P4`):** Stop InfluxDB 3 or kill Terminal 2 (`:8080`), restore it, and verify `queuedMessages` drains to `0` and `skippedIncomplete` stays `0` (startup snapshot hydration).
- **PostgreSQL Outage (`C6`):** Stop PostgreSQL during an alert breach, inspect `/api/dlq/status` (`alertsDiskSpool`), restart PostgreSQL, and verify auto-drain into `/api/alerts`.
- **WAN Cut (`P3` / `SPR-12`):** Stop External Mosquitto (`1884`), trigger an alert or `POST http://localhost:8080/api/durability/external/publish-test`, verify `externalMqtt.outboundPending` rises while local telemetry writes continue at full speed, then restart `:1884` and watch `outboundPending` drain to `0`.
- **Idempotent Remote Command (`SPR-12`):** Publish `{ "commandId": "cmd-1", "action": "PING" }` twice to `kepware/external/commands` on `:1884` and verify `commandsProcessed == 1`, `duplicateCommandsSkipped == 1`.
