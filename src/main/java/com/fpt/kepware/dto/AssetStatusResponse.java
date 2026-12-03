package com.fpt.kepware.dto;

public record AssetStatusResponse(
        String channelName,
        String assetName,
        String nodeId,
        Boolean enabled,
        String status,
        boolean good
) {
}
