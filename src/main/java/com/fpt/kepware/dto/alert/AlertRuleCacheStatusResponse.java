package com.fpt.kepware.dto.alert;

import java.time.Instant;
import java.util.List;

/**
 * Diagnostic summary of the CSV alert rule folder scanner and in-memory rule cache.
 */
public record AlertRuleCacheStatusResponse(
        String directory,
        boolean recursive,
        boolean autoReloadEnabled,
        long scanIntervalMs,
        Instant lastScanAt,
        int filesScanned,
        int totalRules,
        int enabledRules,
        List<String> loadedFiles,
        List<String> errors
) {
}
