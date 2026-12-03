package com.fpt.kepware.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "kepware.retry")
public record KepwareRetryProperties(
        int maxAttempts,
        long initialDelayMs,
        double multiplier,
        long maxDelayMs
) {
    public KepwareRetryProperties {
        if (maxAttempts <= 0) {
            maxAttempts = 3;
        }
        if (initialDelayMs < 0) {
            initialDelayMs = 300;
        }
        if (multiplier < 1.0) {
            multiplier = 2.0;
        }
        if (maxDelayMs <= 0) {
            maxDelayMs = 3000;
        }
    }

    public static KepwareRetryProperties defaults() {
        return new KepwareRetryProperties(3, 300, 2.0, 3000);
    }
}
