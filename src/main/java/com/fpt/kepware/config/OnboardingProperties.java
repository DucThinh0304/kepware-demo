package com.fpt.kepware.config;

import com.fpt.kepware.dto.PublishMode;

import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Configuration for zero-config CSV device onboarding (template catalog, Simulator fallback,
 * Kepware 1:1 channel-to-device provisioning, and IoT Gateway MQTT defaults).
 */
@ConfigurationProperties(prefix = "onboarding")
public record OnboardingProperties(
        String templatesDirectory,
        boolean allowSimulatorFallback,
        String defaultTagGroup,
        PublishMode defaultPublishMode,
        int defaultPublishRateMs,
        int defaultScanRateMs,
        String kepwareMqttBrokerUrl,
        String cycleMqttAgentName,
        String cycleTopic,
        String onChangeMqttAgentName,
        String onChangeTopic
) {
    public OnboardingProperties {
        if (templatesDirectory == null || templatesDirectory.isBlank()) {
            templatesDirectory = "./device-templates";
        }
        if (defaultTagGroup == null || defaultTagGroup.isBlank()) {
            defaultTagGroup = "Monitored";
        }
        if (defaultPublishMode == null) {
            defaultPublishMode = PublishMode.CYCLE;
        }
        if (defaultPublishRateMs <= 0) {
            defaultPublishRateMs = 1000;
        }
        if (defaultScanRateMs <= 0) {
            defaultScanRateMs = 1000;
        }
        if (kepwareMqttBrokerUrl == null || kepwareMqttBrokerUrl.isBlank()) {
            kepwareMqttBrokerUrl = "tcp://127.0.0.1:1883";
        }
        if (cycleMqttAgentName == null || cycleMqttAgentName.isBlank()) {
            cycleMqttAgentName = "AutoMqttCycle";
        }
        if (cycleTopic == null || cycleTopic.isBlank()) {
            cycleTopic = "kepware/cycle";
        }
        if (onChangeMqttAgentName == null || onChangeMqttAgentName.isBlank()) {
            onChangeMqttAgentName = "AutoMqttOnChange";
        }
        if (onChangeTopic == null || onChangeTopic.isBlank()) {
            onChangeTopic = "kepware/onchange";
        }
    }

    public static OnboardingProperties defaults() {
        return new OnboardingProperties(
                "./device-templates",
                true,
                "Monitored",
                PublishMode.CYCLE,
                1000,
                1000,
                "tcp://127.0.0.1:1883",
                "AutoMqttCycle",
                "kepware/cycle",
                "AutoMqttOnChange",
                "kepware/onchange");
    }
}
