package com.fpt.edgerelay.dto;

import java.util.List;

public record RelayDeviceRequest(
        String serialNumber,
        String channel,
        String device,
        String tagGroup,
        String publishMode,
        List<String> tags,
        Boolean enabled
) {
}
