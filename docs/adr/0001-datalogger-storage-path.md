# ADR 0001: Store telemetry through Kepware DataLogger, not the MQTT broker

- Status: Accepted (15 Dec 2026)
- Owner decision: edge-relay is removed and DataLogger with Store & Forward is the storage path.
- Design: [../datalogger-architecture-v6.md](../datalogger-architecture-v6.md)

## Context

Telemetry was stored through Kepware IoT Gateway → Mosquitto → Spring → InfluxDB, with the broker as
the buffer (persistent session, manual acks). A separate service, edge-relay, polled Kepware over OPC-UA
into its own database and let Spring backfill gaps for interval-published devices.

Problems:

| Problem | Effect |
|---|---|
| The IoT Gateway → broker leg has no disk buffer | Broker down or unreachable = readings recovered only through the edge-relay backfill |
| edge-relay polls at an interval | Changes between polls are missed |
| edge-relay backfill covers only interval-published (`CYCLE`) devices | On-change devices had no recovery |
| edge-relay is a second service with its own database | More to run, configure and maintain |
| It rebuilds in custom code what Kepware DataLogger + Store & Forward already does | Duplicate effort |

## Decision

- Kepware DataLogger (narrow format, Store & Forward on) writes every reading into one append-only
  PostgreSQL table, `telemetry_landing`, with no trigger.
- Spring's `TelemetryIngestor` is the only InfluxDB writer. It writes InfluxDB, evaluates alerts and
  marks rows ingested in one PostgreSQL transaction.
- MQTT stays for the live view only (best effort).
- edge-relay and its integration in the main app are deleted. The MQTT → InfluxDB storage path is
  deleted after cutover.
- Phase 1 is demo first: prove no data loss on 3–5 assets; scale work comes later.

## Consequences

- Positive: broker, Spring and InfluxDB outages lose nothing (readings wait in Store & Forward or in
  PostgreSQL); one service and one database fewer; ingestion logic stays in tested Java code.
- Negative: DataLogger becomes critical; data reaches InfluxDB 2–5 s later (live view unaffected);
  Store & Forward has a size limit; a Kepware restart still leaves a gap (recorded, not hidden);
  DataLogger is a paid plug-in after the trial; narrow-format insert rate must be measured before
  production.
- Until cutover, the old MQTT path runs without edge-relay backfill, so it can show gaps during broker
  outages. This is accepted.
