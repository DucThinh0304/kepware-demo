package com.fpt.edgerelay.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "edge-relay")
public record EdgeRelayProperties(
        long pollIntervalMs,
        long publishIntervalMs,
        int overlapSeconds,
        int retentionDays,
        int batchSize,
        boolean opcuaEnabled,
        String opcuaEndpointUrl,
        int opcuaNamespaceIndex,
        String opcuaSecurityPolicy,
        String opcuaUsername,
        String opcuaPassword,
        long opcuaRequestTimeoutMs,
        boolean mqttEnabled,
        String mqttBrokerUrl,
        String mqttClientId,
        String mqttUsername,
        String mqttPassword,
        int mqttQos,
        String cycleTopic,
        String onChangeTopic,
        String cursorName
) {
    public EdgeRelayProperties {
        if (pollIntervalMs <= 0) pollIntervalMs = 1000L;
        if (publishIntervalMs <= 0) publishIntervalMs = 500L;
        if (overlapSeconds < 0) overlapSeconds = 25;
        if (retentionDays <= 0) retentionDays = 7;
        if (batchSize <= 0) batchSize = 200;
        if (opcuaEndpointUrl == null || opcuaEndpointUrl.isBlank()) {
            opcuaEndpointUrl = "opc.tcp://127.0.0.1:49320";
        }
        if (opcuaNamespaceIndex <= 0) opcuaNamespaceIndex = 2;
        if (opcuaSecurityPolicy == null || opcuaSecurityPolicy.isBlank()) {
            opcuaSecurityPolicy = "None";
        }
        if (opcuaUsername == null) opcuaUsername = "";
        if (opcuaPassword == null) opcuaPassword = "";
        if (opcuaRequestTimeoutMs <= 0) opcuaRequestTimeoutMs = 5000L;
        if (mqttBrokerUrl == null || mqttBrokerUrl.isBlank()) {
            mqttBrokerUrl = "tcp://127.0.0.1:1883";
        }
        if (mqttClientId == null || mqttClientId.isBlank()) {
            mqttClientId = "edge-relay-publisher";
        }
        if (mqttUsername == null) mqttUsername = "";
        if (mqttPassword == null) mqttPassword = "";
        if (mqttQos < 0 || mqttQos > 2) mqttQos = 1;
        if (cycleTopic == null || cycleTopic.isBlank()) cycleTopic = "kepware/cycle";
        if (onChangeTopic == null || onChangeTopic.isBlank()) onChangeTopic = "kepware/onchange";
        if (cursorName == null || cursorName.isBlank()) cursorName = "local-mosquitto";
    }

    public static EdgeRelayProperties defaults() {
        return new EdgeRelayProperties(
                1000L, 500L, 25, 7, 200,
                true, "opc.tcp://127.0.0.1:49320", 2, "None", "", "", 5000L,
                true, "tcp://127.0.0.1:1883", "edge-relay-publisher", "", "", 1,
                "kepware/cycle", "kepware/onchange", "local-mosquitto");
    }
}
