package com.fpt.kepware.dto;

import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Positive;

/** Hand-written read-only SQL: {@code influx} = telemetry (InfluxDB 3), {@code postgres} = alerts and onboarding. */
public record SqlQueryRequest(
        @NotNull Database database,
        @NotBlank String sql,
        @Positive @Max(10_000) Integer limit
) {
    public enum Database { influx, postgres }

    public int resolvedLimit() {
        return limit == null ? 1000 : limit;
    }
}
