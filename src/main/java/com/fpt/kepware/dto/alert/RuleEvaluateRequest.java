package com.fpt.kepware.dto.alert;

import java.util.Map;

/**
 * Dry-run evaluation payload. When signals is empty/null, the service falls back to the asset's
 * current live snapshot in DeviceSnapshotCache.
 */
public record RuleEvaluateRequest(
        Map<String, Object> signals,
        Map<String, Object> prevSignals
) {
}
