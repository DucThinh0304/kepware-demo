package com.fpt.kepware.dto.onboarding;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Positive;
import jakarta.validation.constraints.PositiveOrZero;

/**
 * Maps a client-friendly logical metric name (e.g., "temperature") to Kepware tag
 * and IoT Gateway item parameters.
 */
public record MetricTemplate(
        String tagName,
        @NotBlank(message = "address is required")
        String address,
        Integer dataType,
        Integer readWriteAccess,
        @Positive
        Integer scanRateMs,
        @PositiveOrZero
        Double deadbandPercent,
        String unit,
        String description
) {
    public MetricTemplate {
        if (dataType == null) {
            dataType = 8; // Kepware Float
        }
        if (readWriteAccess == null) {
            readWriteAccess = 1; // Read/Write
        }
        if (scanRateMs == null || scanRateMs <= 0) {
            scanRateMs = 1000;
        }
        if (deadbandPercent == null || deadbandPercent < 0) {
            deadbandPercent = 0.0;
        }
    }

    public String resolvedTagName(String fallbackMetricKey) {
        return (tagName != null && !tagName.isBlank()) ? tagName.trim() : fallbackMetricKey;
    }
}
