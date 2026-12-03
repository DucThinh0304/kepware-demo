package com.fpt.kepware.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Configuration properties for multi-condition alert rule evaluation and dual alert storage.
 */
@ConfigurationProperties(prefix = "alerts")
public record AlertProperties(
        boolean enabled,
        boolean validateSignalsAgainstKepware,
        Storage storage
) {
    public AlertProperties {
        if (storage == null) {
            storage = new Storage(true, true, "asset_alerts");
        }
    }

    public record Storage(
            boolean postgresAlertsEnabled,
            boolean influxdbAlertsEnabled,
            String influxdbTable
    ) {
        public Storage {
            if (influxdbTable == null || influxdbTable.isBlank()) {
                influxdbTable = "asset_alerts";
            }
        }
    }

    public static AlertProperties defaults() {
        return new AlertProperties(true, false, new Storage(true, true, "asset_alerts"));
    }
}
