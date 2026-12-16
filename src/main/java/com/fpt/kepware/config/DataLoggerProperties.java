package com.fpt.kepware.config;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.ConstructorBinding;

/**
 * Configuration for the DataLogger PostgreSQL landing ingestor and pipeline health monitor.
 */
@ConfigurationProperties(prefix = "datalogger")
public record DataLoggerProperties(
        boolean enabled,
        long pollIntervalMs,
        String influxTable,
        String itemTsZone,
        String unknownItemDeadLetterFile,
        long initialBackoffMs,
        long maxBackoffMs,
        boolean evaluateAlerts,
        long healthStatusIntervalMs,
        long landingLagWarnSeconds,
        long reorderWindowMs
) {
    public static final String DEFAULT_INFLUX_TABLE = "device_telemetry_v2";
    /** Claim only landing rows older than this, so both paths' copies of a reading are usually seen together. */
    public static final long DEFAULT_REORDER_WINDOW_MS = 2000L;
    public static final String DEFAULT_UNKNOWN_ITEM_DLQ = "./dead-letter/unknown-items.jsonl";

    @ConstructorBinding
    public DataLoggerProperties {
        if (pollIntervalMs <= 0) {
            pollIntervalMs = 1000L;
        }
        if (influxTable == null || influxTable.isBlank()) {
            influxTable = DEFAULT_INFLUX_TABLE;
        }
        if (itemTsZone == null || itemTsZone.isBlank()) {
            itemTsZone = "UTC";
        }
        if (unknownItemDeadLetterFile == null || unknownItemDeadLetterFile.isBlank()) {
            unknownItemDeadLetterFile = DEFAULT_UNKNOWN_ITEM_DLQ;
        }
        if (initialBackoffMs <= 0) {
            initialBackoffMs = 500L;
        }
        if (maxBackoffMs < initialBackoffMs) {
            maxBackoffMs = Math.max(initialBackoffMs, 30_000L);
        }
        if (healthStatusIntervalMs <= 0) {
            healthStatusIntervalMs = 10_000L;
        }
        if (reorderWindowMs < 0) {
            reorderWindowMs = 0L;
        }
        if (landingLagWarnSeconds <= 0) {
            landingLagWarnSeconds = 15L;
        }
    }

    public static DataLoggerProperties defaults() {
        return new DataLoggerProperties(
                true,
                1000L,
                DEFAULT_INFLUX_TABLE,
                "UTC",
                DEFAULT_UNKNOWN_ITEM_DLQ,
                500L,
                30_000L,
                true,
                10_000L,
                15L,
                DEFAULT_REORDER_WINDOW_MS);
    }
}
