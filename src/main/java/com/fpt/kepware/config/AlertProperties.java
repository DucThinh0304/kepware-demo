package com.fpt.kepware.config;

import org.jspecify.annotations.Nullable;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.ConstructorBinding;

/**
 * Configuration properties for multi-condition alert rule evaluation, CSV rule folder scanning,
 * and dual alert storage.
 */
@ConfigurationProperties(prefix = "alerts")
public record AlertProperties(
        boolean enabled,
        boolean validateSignalsAgainstKepware,
        Rules rules,
        Storage storage,
        long lateThresholdSeconds
) {
    public static final long DEFAULT_LATE_THRESHOLD_SECONDS = 60L;

    public AlertProperties(boolean enabled, boolean validateSignalsAgainstKepware, Storage storage) {
        this(enabled, validateSignalsAgainstKepware, Rules.defaults(), storage, DEFAULT_LATE_THRESHOLD_SECONDS);
    }

    public AlertProperties(boolean enabled, boolean validateSignalsAgainstKepware, Rules rules, Storage storage) {
        this(enabled, validateSignalsAgainstKepware, rules, storage, DEFAULT_LATE_THRESHOLD_SECONDS);
    }

    @ConstructorBinding
    public AlertProperties {
        if (rules == null) {
            rules = Rules.defaults();
        }
        if (storage == null) {
            storage = new Storage(true, true, "asset_alerts");
        }
        if (lateThresholdSeconds <= 0) {
            lateThresholdSeconds = DEFAULT_LATE_THRESHOLD_SECONDS;
        }
    }

    public record Rules(
            String directory,
            String defaultFile,
            boolean recursive,
            boolean autoReloadEnabled,
            long scanIntervalMs,
            boolean createDirectoryIfMissing
    ) {
        public Rules {
            if (directory == null || directory.isBlank()) {
                directory = "./alert-rules";
            }
            if (defaultFile == null || defaultFile.isBlank()) {
                defaultFile = "alert-rules.csv";
            }
            if (scanIntervalMs <= 0) {
                scanIntervalMs = 5000L;
            }
        }

        public static Rules defaults() {
            return new Rules("./alert-rules", "alert-rules.csv", false, true, 5000L, true);
        }
    }

    public record Storage(
            boolean postgresAlertsEnabled,
            boolean influxdbAlertsEnabled,
            String influxdbTable,
            @Nullable String postgresOutboxFile,
            @Nullable String influxDeadLetterFile
    ) {
        public static final String DEFAULT_POSTGRES_OUTBOX_FILE = "./dead-letter/alerts-outbox.jsonl";
        public static final String DEFAULT_INFLUX_DEAD_LETTER_FILE = "./dead-letter/alerts.lp";

        public Storage(boolean postgresAlertsEnabled, boolean influxdbAlertsEnabled, String influxdbTable) {
            this(postgresAlertsEnabled, influxdbAlertsEnabled, influxdbTable,
                    DEFAULT_POSTGRES_OUTBOX_FILE, DEFAULT_INFLUX_DEAD_LETTER_FILE);
        }

        @ConstructorBinding
        public Storage {
            if (influxdbTable == null || influxdbTable.isBlank()) {
                influxdbTable = "asset_alerts";
            }
            if (postgresOutboxFile == null || postgresOutboxFile.isBlank()) {
                postgresOutboxFile = DEFAULT_POSTGRES_OUTBOX_FILE;
            }
            if (influxDeadLetterFile == null || influxDeadLetterFile.isBlank()) {
                influxDeadLetterFile = DEFAULT_INFLUX_DEAD_LETTER_FILE;
            }
        }
    }

    public static AlertProperties defaults() {
        return new AlertProperties(true, false, Rules.defaults(), new Storage(true, true, "asset_alerts"),
                DEFAULT_LATE_THRESHOLD_SECONDS);
    }
}
