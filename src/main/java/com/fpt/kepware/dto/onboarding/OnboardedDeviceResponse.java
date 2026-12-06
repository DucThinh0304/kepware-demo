package com.fpt.kepware.dto.onboarding;

import java.time.Instant;
import java.util.List;

import com.fpt.kepware.dto.PublishMode;

/**
 * Business-friendly view of an onboarded device and its monitored metrics,
 * plus internal Kepware mapping metadata for operational diagnostics.
 */
public record OnboardedDeviceResponse(
        Long id,
        String serialNumber,
        String deviceType,
        String deviceName,
        String deviceAddress,
        PublishMode publishMode,
        OnboardedDeviceStatus status,
        String lastError,
        String kepwareChannel,
        String kepwareDevice,
        String kepwareTagGroup,
        String kepwareDriver,
        String kepwareMqttAgent,
        List<MonitorSummary> monitors,
        Instant createdAt,
        Instant updatedAt
) {
    public record MonitorSummary(
            String metricName,
            String kepwareTagName,
            String kepwareAddress,
            String kepwareIotItemName,
            Integer dataType,
            Integer scanRateMs,
            String unit,
            boolean enabled
    ) {
    }
}
