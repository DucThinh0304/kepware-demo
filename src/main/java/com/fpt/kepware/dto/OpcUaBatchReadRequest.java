package com.fpt.kepware.dto;

import java.util.List;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotEmpty;

public record OpcUaBatchReadRequest(
        @NotEmpty List<@NotBlank String> nodeIds
) {
}
