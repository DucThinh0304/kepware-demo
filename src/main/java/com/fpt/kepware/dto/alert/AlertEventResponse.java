package com.fpt.kepware.dto.alert;

import java.time.Instant;
import java.util.Map;

public record AlertEventResponse(
        Long id,
        Long ruleId,
        String ruleName,
        String channelName,
        String assetName,
        String publishMode,
        AlertSeverity severity,
        AlertStatus status,
        String message,
        String mvelExpression,
        Map<String, Object> signalSnapshot,
        Instant triggeredAt,
        Instant acknowledgedAt,
        String acknowledgedBy,
        String acknowledgeNote,
        Instant resolvedAt,
        Boolean late
) {
}
