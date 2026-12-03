package com.fpt.kepware.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "telemetry")
public record TelemetryProperties(
        int expectedTagsPerDevice,
        boolean requireCompleteSnapshot
) {
}
