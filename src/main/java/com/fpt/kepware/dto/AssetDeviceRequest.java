package com.fpt.kepware.dto;

import jakarta.validation.constraints.NotBlank;

public record AssetDeviceRequest(
        @NotBlank String channelName,
        @NotBlank String assetName,
        @NotBlank String driver,
        Integer deviceModel,
        @NotBlank String deviceId,
        // Kepware servermain.DEVICE_SCAN_MODE (2 = "Request All Data at Scan Rate") and its rate; null = Kepware default
        Integer scanMode,
        Integer scanModeRateMs
) {
    public AssetDeviceRequest(String channelName, String assetName, String driver, Integer deviceModel, String deviceId) {
        this(channelName, assetName, driver, deviceModel, deviceId, null, null);
    }
}
