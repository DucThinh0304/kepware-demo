package com.fpt.kepware.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Configuration for the External Mosquitto Pub/Sub bridge (across firewall or local port 1884 WAN simulator),
 * isolated with its own outbound queue and cursor so WAN drops never block local telemetry writes.
 */
@ConfigurationProperties(prefix = "mqtt.external")
public record ExternalMqttProperties(
        boolean enabled,
        String brokerUrl,
        String clientId,
        String username,
        String password,
        int qos,
        String alertPublishTopic,
        String commandAckTopic,
        String commandSubscribeTopic,
        String diskSpoolFile,
        long reconnectDelayMs,
        long flushIntervalMs
) {
    public ExternalMqttProperties {
        if (brokerUrl == null || brokerUrl.isBlank()) {
            brokerUrl = "tcp://127.0.0.1:1884";
        }
        if (clientId == null || clientId.isBlank()) {
            clientId = "kepware-spring-external-bridge";
        }
        if (username == null) {
            username = "";
        }
        if (password == null) {
            password = "";
        }
        if (qos < 0 || qos > 2) {
            qos = 1;
        }
        if (alertPublishTopic == null || alertPublishTopic.isBlank()) {
            alertPublishTopic = "kepware/external/alerts";
        }
        if (commandAckTopic == null || commandAckTopic.isBlank()) {
            commandAckTopic = "kepware/external/command-acks";
        }
        if (commandSubscribeTopic == null || commandSubscribeTopic.isBlank()) {
            commandSubscribeTopic = "kepware/external/commands";
        }
        if (diskSpoolFile == null || diskSpoolFile.isBlank()) {
            diskSpoolFile = "./dead-letter/external-mqtt-outbox.jsonl";
        }
        if (reconnectDelayMs <= 0) {
            reconnectDelayMs = 5000L;
        }
        if (flushIntervalMs <= 0) {
            flushIntervalMs = 1000L;
        }
    }

    public static ExternalMqttProperties defaults() {
        return new ExternalMqttProperties(
                false,
                "tcp://127.0.0.1:1884",
                "kepware-spring-external-bridge",
                "",
                "",
                1,
                "kepware/external/alerts",
                "kepware/external/command-acks",
                "kepware/external/commands",
                "./dead-letter/external-mqtt-outbox.jsonl",
                5000L,
                1000L);
    }
}
