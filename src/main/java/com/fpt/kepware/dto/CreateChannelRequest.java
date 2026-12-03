package com.fpt.kepware.dto;

import com.fasterxml.jackson.annotation.JsonProperty;

import jakarta.validation.constraints.NotBlank;

/** Uses Kepware's own property names as JSON keys. */
public record CreateChannelRequest(
        @NotBlank @JsonProperty("common.ALLTYPES_NAME") String name,
        @JsonProperty("common.ALLTYPES_DESCRIPTION") String description,
        @NotBlank @JsonProperty("servermain.MULTIPLE_TYPES_DEVICE_DRIVER") String driver
) {
}
