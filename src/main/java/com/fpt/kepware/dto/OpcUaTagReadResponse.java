package com.fpt.kepware.dto;

import java.time.Instant;

public record OpcUaTagReadResponse(
        String nodeId,
        Object value,
        String dataType,
        String status,
        boolean good,
        Instant sourceTime,
        Instant serverTime
) {
}
