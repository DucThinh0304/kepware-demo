package com.fpt.kepware.dto;

import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Positive;

/** Optional fields left null keep Kepware's defaults (publishMode defaults to CYCLE). */
public record MqttClientRequest(
        @NotBlank String name,
        String description,
        Boolean enabled,
        @NotBlank String url,          // e.g. tcp://broker:1883 or ssl://broker:8883
        @NotBlank String topic,
        @Min(0) @Max(2) Integer qos,
        PublishMode publishMode,
        @Positive Integer publishRateMs,
        String clientId,
        String username,
        String password
) {
}
