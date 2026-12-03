package com.fpt.kepware.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "influxdb")
public record InfluxDbProperties(
        boolean enabled,
        String host,
        String token,
        String database,
        String table
) {
}
