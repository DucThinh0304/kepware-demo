package com.fpt.kepware.dto;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Positive;
import jakarta.validation.constraints.PositiveOrZero;

/** A Kepware tag published by an IoT Gateway agent. */
public record IotItemRequest(
        @NotBlank String serverTag,    // e.g. Channel1.Asset001.TemperatureSignals.CurrentTemperature
        Boolean enabled,
        PublishMode publishMode,
        @Positive Integer scanRateMs,
        @PositiveOrZero Double deadbandPercent
) {
}
