package com.fpt.kepware.dto.alert;

import jakarta.validation.constraints.Size;

public record AcknowledgeAlertRequest(
        @Size(max = 120, message = "acknowledgedBy must be at most 120 characters")
        String acknowledgedBy,
        @Size(max = 1000, message = "note must be at most 1000 characters")
        String note
) {
}
