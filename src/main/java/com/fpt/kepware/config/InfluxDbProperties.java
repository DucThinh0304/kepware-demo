package com.fpt.kepware.config;

import org.jspecify.annotations.Nullable;
import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * @param deadLetterFile line-protocol file receiving rows InfluxDB rejects as invalid (HTTP 4xx data
 *                       errors), so they are never silently lost; replay with {@code influxdb3 write --file}.
 *                       Defaults to {@code ./dead-letter/telemetry.lp}.
 */
@ConfigurationProperties(prefix = "influxdb")
public record InfluxDbProperties(
        boolean enabled,
        String host,
        String token,
        String database,
        String table,
        @Nullable Batch batch,
        @Nullable String deadLetterFile
) {

    public static final String DEFAULT_DEAD_LETTER_FILE = "./dead-letter/telemetry.lp";

    /**
     * Telemetry write batching. Writes are always asynchronous and acknowledged to MQTT only after
     * InfluxDB stores them; {@code enabled=false} (or no section) sends every MQTT message on its own.
     *
     * @param maxSize         rows per InfluxDB request; a batch is sent as soon as it is full
     * @param maxMessages     MQTT messages per batch; keep it <= the broker's in-flight limit
     *                        (Mosquitto {@code max_inflight_messages}, default 20), because the broker
     *                        sends no more until these are acknowledged
     * @param flushIntervalMs longest a row waits before being sent, even if the batch is not full
     * @param queueCapacity   MQTT messages buffered; when full, MQTT intake waits (nothing is dropped)
     */
    public record Batch(boolean enabled, int maxSize, int maxMessages, long flushIntervalMs, int queueCapacity) {
    }
}
