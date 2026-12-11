package com.fpt.kepware.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Configuration for connecting the main Kepware backend (:8080) to the standalone
 * upstream Edge Relay service (:8081) over REST for onboarding sync, history backfill, and health.
 */
@ConfigurationProperties(prefix = "upstream-relay")
public record UpstreamRelayProperties(
        boolean enabled,
        String baseUrl,
        boolean syncOnboarding,
        boolean disableIotGatewayMqtt
) {
    public UpstreamRelayProperties {
        if (baseUrl == null || baseUrl.isBlank()) {
            baseUrl = "http://127.0.0.1:8081";
        }
    }

    public static UpstreamRelayProperties defaults() {
        return new UpstreamRelayProperties(false, "http://127.0.0.1:8081", true, true);
    }
}
