# ADR 0001: Two paths into one inbox: Kepware → Mosquitto → Spring, with a DataLogger safety net

- Status: Accepted (15 Dec 2026), revised 16 Dec 2026
- Owner decisions: edge-relay is removed; Kepware DataLogger with Store & Forward is used;
  Kepware → Mosquitto → Spring is the main, demonstrated path.
- Design: [../datalogger-architecture-v7.md](../datalogger-architecture-v7.md)

## Context

Telemetry was stored through Kepware IoT Gateway → Mosquitto → Spring → InfluxDB, with the broker as
the only buffer. A separate service, edge-relay, polled Kepware over OPC-UA into its own database and let
Spring backfill gaps for interval-published devices.

| Problem | Effect |
|---|---|
| The IoT Gateway → broker leg has no disk buffer | Broker down, crashed or overflowing = readings lost on that path |
| edge-relay polled at an interval | Changes between polls were missed |
| edge-relay backfill covered only `CYCLE` devices | On-change devices had no recovery |
| edge-relay was a second service with its own database | More to run and maintain |
| It rebuilt in custom code what Kepware DataLogger + Store & Forward already does | Duplicate effort |

A first step (15 Dec) made DataLogger the only storage path and MQTT live-only. On 16 Dec the owner
asked to keep Kepware → Mosquitto → Spring as the main path, so the design became two paths.

## Decision

- **Two independent paths** carry every reading into one PostgreSQL table, `telemetry_landing`:
  IoT Gateway → Mosquitto → Spring's MQTT inbox (persistent session, ack only after the insert commits),
  and DataLogger with Store & Forward.
- **Spring's `TelemetryIngestor` is the only writer** of InfluxDB and the only alert evaluator. It keeps
  the first copy of each reading (`item_id` + Kepware timestamp) and writes InfluxDB, alerts and the
  external-broker outbox in one transaction.
- edge-relay and its integration are deleted.
- Demo first: prove no data loss on 4 Kepware Simulator assets; scale work comes later.

## Consequences

- Positive: any single failure (Mosquitto, Spring, PostgreSQL, InfluxDB, IoT Gateway agent or
  DataLogger) loses nothing; the demo can show which path saved each window; one service and one
  database fewer than before; logic stays in tested Java code.
- Negative: every reading is stored twice in PostgreSQL; duplicate detection relies on both paths
  carrying the same Kepware timestamp (spike S1b); data reaches InfluxDB about 3 s later (live view
  unaffected); broker and Store & Forward sizes still bound the outage you can survive; a Kepware
  restart still leaves a gap (recorded, not hidden); DataLogger and IoT Gateway are paid plug-ins after
  the trial.
