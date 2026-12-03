package com.fpt.kepware.dto;

import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;

/** Optional fields left null keep Kepware's defaults. */
public record RestServerRequest(
        @NotBlank String name,
        String description,
        Boolean enabled,
        String networkAdapter,
        @Min(1) @Max(65535) Integer port,
        Boolean useHttps,
        Boolean enableWriteEndpoint,
        Boolean allowAnonymousLogin
) {
}
