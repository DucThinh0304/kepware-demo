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
        Map<String, MetricTemplate> metrics,
        // Optional Kepware device Scan Mode (2 = "Request All Data at Scan Rate") and rate. The data-loss demo
        // needs 2 so the MQTT and DataLogger copies of a reading share one timestamp. null = Kepware default.
        Integer deviceScanMode,
        Integer deviceScanRateMs,
        // Optional IoT item "Send every scan". false = send on change only (needed by the data-loss demo:
        // with it on, unchanged values are resent with a new time). null = follow the publish mode.
        Boolean sendEveryScan
) {
    public DeviceTemplate(String deviceType, String description, String driver, Integer deviceModel,
                          Boolean requiresDeviceAddress, String defaultTagGroup, PublishMode defaultPublishMode,
                          Integer defaultScanRateMs, Map<String, MetricTemplate> metrics) {
        this(deviceType, description, driver, deviceModel, requiresDeviceAddress, defaultTagGroup,
                defaultPublishMode, defaultScanRateMs, metrics, null, null, null);
    }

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
