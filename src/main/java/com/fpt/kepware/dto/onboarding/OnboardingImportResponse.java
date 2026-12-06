package com.fpt.kepware.dto.onboarding;

import java.time.Instant;
import java.util.List;

/**
 * Aggregated result of a CSV device onboarding import or dry-run preview.
 */
public record OnboardingImportResponse(
        boolean dryRun,
        Instant processedAt,
        int totalCsvRows,
        int devicesProcessed,
        int created,
        int updated,
        int unchanged,
        int failed,
        List<DeviceProvisioningResult> results
) {
}
