-- DataLogger's narrow format requires its _NUMERICID field (a numeric item id, NOT the value) to be mapped
-- to some column. Give it its own column so num_value is not filled with that id: DataLogger maps
-- _VALUE -> str_value and _NUMERICID -> dl_numeric_id, and TelemetryIngestor parses str_value.
-- Idempotent. Apply after 001 + 002, with owner approval. Nullable, no constraint: a DataLogger insert
-- can never fail on it. MQTT rows leave it NULL.

ALTER TABLE telemetry_landing ADD COLUMN IF NOT EXISTS dl_numeric_id bigint;
