package com.fpt.edgerelay.dto;

import java.time.Instant;

public record RelayHistoryItem(
        Long id,
        Instant dbInsertTime,
        Instant eventTimestamp,
        String channel,
        String device,
        String publishMode,
        String payloadJson
) {
}
