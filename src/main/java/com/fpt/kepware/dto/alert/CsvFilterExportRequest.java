package com.fpt.kepware.dto.alert;

import com.fpt.kepware.dto.PublishMode;

import jakarta.validation.Valid;

/**
 * Request body for exporting InfluxDB 3 telemetry to a new CSV file filtered by a dynamic MVEL condition.
 * Provide exactly one of expression, conditionGroup, or ruleId.
 */
public record CsvFilterExportRequest(
        String channel,
        String device,
        PublishMode mode,
        String range,
        String start,
        String stop,
        Integer limit,
        String expression,
        @Valid
        ConditionGroup conditionGroup,
        Long ruleId
) {
    public String resolvedRange() {
        return (range == null || range.isBlank()) ? "-1h" : range.trim();
    }

    public int resolvedLimit() {
        return (limit == null || limit <= 0) ? 10_000 : limit;
    }
}
