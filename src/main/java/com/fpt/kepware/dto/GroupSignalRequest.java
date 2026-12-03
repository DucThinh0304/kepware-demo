package com.fpt.kepware.dto;

import jakarta.validation.constraints.NotBlank;

public record GroupSignalRequest(
        @NotBlank String channelName,
        @NotBlank String assetName,
        @NotBlank String groupName,
        String description
) {
}
