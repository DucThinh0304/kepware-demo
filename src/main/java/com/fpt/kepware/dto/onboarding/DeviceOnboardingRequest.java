package com.fpt.kepware.dto.onboarding;

import java.util.List;

import com.fasterxml.jackson.annotation.JsonAlias;
import com.fpt.kepware.dto.PublishMode;

import jakarta.validation.constraints.NotBlank;

/**
 * JSON payload for zero-config single-device onboarding (and elements of a batch JSON import).
 * Accepts both camelCase and snake_case property names to match the CSV column schema.
 */
public record DeviceOnboardingRequest(
        @NotBlank(message = "deviceType is required")
        @JsonAlias("device_type")
        String deviceType,

        @NotBlank(message = "serialNumber is required")
        @JsonAlias("serial_number")
        String serialNumber,

        @NotBlank(message = "deviceName is required")
        @JsonAlias("device_name")
        String deviceName,

        @JsonAlias({"monitor", "metrics", "signals"})
        List<String> monitors,

        @JsonAlias({"device_address", "ip_address", "ip"})
        String deviceAddress,

        @JsonAlias("publish_mode")
        PublishMode publishMode
) {
}
