package com.fpt.edgerelay.dto;

import java.time.Instant;

public record TagValueReading(
        String tagName,
        Object value,
        boolean good,
        Instant timestamp
) {
}
