package com.fpt.kepware.dto.onboarding;

import java.util.List;

import jakarta.validation.constraints.NotEmpty;

/**
 * Batch JSON payload for zero-config onboarding of multiple devices in a single request
 * ({@code POST /api/onboarding/import} with {@code Content-Type: application/json}).
 *
 * <p>Per-item validation is performed inside {@code DeviceOnboardingService} so an invalid item
 * is reported as {@code FAILED} without aborting valid devices in the same batch.
 */
public record BatchDeviceOnboardingRequest(
        @NotEmpty(message = "devices list must not be empty")
        List<DeviceOnboardingRequest> devices
) {
}
