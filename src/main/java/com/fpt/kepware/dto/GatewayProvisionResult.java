package com.fpt.kepware.dto;

import java.util.List;
import java.util.Map;

/** Outcome of {@code POST /api/iot-gateway/provision}; with dryRun nothing is created. */
public record GatewayProvisionResult(
        String agentName,
        String topic,
        PublishMode publishMode,
        boolean dryRun,
        boolean agentCreated,
        List<String> createdItems,
        List<String> existingItems,
        Map<String, String> errors
) {
}
