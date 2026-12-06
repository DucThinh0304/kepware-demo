package com.fpt.kepware.dto.onboarding;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

import com.fpt.kepware.dto.PublishMode;

import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;

/**
 * Reusable Kepware driver &amp; metric mapping profile for a business device type
 * (e.g., Pump, CNC_Machine, Modbus_Pump).
 */
public record DeviceTemplate(
        @NotBlank(message = "deviceType is required")
        String deviceType,
        String description,
        @NotBlank(message = "driver is required")
        String driver,
        Integer deviceModel,
        Boolean requiresDeviceAddress,
        String defaultTagGroup,
        PublishMode defaultPublishMode,
        Integer defaultScanRateMs,
        @Valid
        Map<String, MetricTemplate> metrics
) {
    public DeviceTemplate {
        deviceModel = deviceModel == null ? 0 : deviceModel;
        requiresDeviceAddress = requiresDeviceAddress != null && requiresDeviceAddress;
        if (defaultTagGroup == null || defaultTagGroup.isBlank()) {
            defaultTagGroup = "Monitored";
        }
        if (defaultPublishMode == null) {
            defaultPublishMode = PublishMode.CYCLE;
        }
        if (defaultScanRateMs == null || defaultScanRateMs <= 0) {
            defaultScanRateMs = 1000;
        }
        metrics = metrics == null
                ? Map.of()
                : Collections.unmodifiableMap(new LinkedHashMap<>(metrics));
    }
}
