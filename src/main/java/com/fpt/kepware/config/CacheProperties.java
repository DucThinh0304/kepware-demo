package com.fpt.kepware.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "cache")
public record CacheProperties(
        long ttlSeconds,
        long maxSize
) {
    public CacheProperties {
        if (ttlSeconds <= 0) {
            ttlSeconds = 60;
        }
        if (maxSize <= 0) {
            maxSize = 500;
        }
    }
}
