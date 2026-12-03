package com.fpt.kepware.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "opcua")
public record OpcUaProperties(
        boolean enabled,
        String endpointUrl,
        String securityPolicy,
        String username,
        String password,
        int namespaceIndex,
        long requestTimeoutMs
) {
}
