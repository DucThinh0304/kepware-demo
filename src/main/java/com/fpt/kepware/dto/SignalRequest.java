package com.fpt.kepware.dto;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Positive;

public record SignalRequest(
        @NotBlank String channelName,
        @NotBlank String assetName,
        @NotBlank String groupName,
        @NotBlank String signalName,
        @NotBlank String address,
        Integer dataType,
        Integer readWriteAccess,
        @Positive Integer scanRateMilliseconds,
        String description
) {
}
