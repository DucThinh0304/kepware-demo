package com.fpt.kepware.dto.onboarding;

import java.util.List;

import com.fpt.kepware.dto.PublishMode;

/**
 * Per-device outcome produced by CSV onboarding (both dry-run preview and live provisioning).
 */
public record DeviceProvisioningResult(
        String serialNumber,
        String deviceType,
        String deviceName,
        Action action,
        PublishMode publishMode,
        String kepwareChannel,
        String kepwareDevice,
        String kepwareTagGroup,
        String kepwareDriver,
        String mqttAgent,
        List<String> monitorsCreated,
        List<String> monitorsExisting,
        List<String> warnings,
        String error
) {
    public enum Action {
        CREATED,
        UPDATED,
        UNCHANGED,
        PLANNED_CREATE,
        PLANNED_UPDATE,
        FAILED
    }

    public static DeviceProvisioningResult failed(
            String serialNumber,
            String deviceType,
            String deviceName,
            String kepwareChannel,
            String kepwareDevice,
            String error,
            List<String> warnings) {
        return new DeviceProvisioningResult(
                serialNumber,
                deviceType,
                deviceName,
                Action.FAILED,
                null,
                kepwareChannel,
                kepwareDevice,
                null,
                null,
                null,
                List.of(),
                List.of(),
                warnings == null ? List.of() : List.copyOf(warnings),
                error);
    }
}
