package com.fpt.kepware.dto;

import jakarta.validation.constraints.NotBlank;

public record AssetDeviceRequest(
        @NotBlank String channelName,
        @NotBlank String assetName,
        @NotBlank String driver,
        Integer deviceModel,
        @NotBlank String deviceId
) {
}
