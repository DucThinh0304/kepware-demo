package com.fpt.kepware.dto;

import java.util.List;

import jakarta.validation.constraints.AssertTrue;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Positive;

/**
 * One-call IoT Gateway setup: an MQTT client agent plus IoT items for the chosen tags.
 *
 * @param devices whole devices to publish (every tag they have): an onboarded serial number
 *                ("SN-PUMP-001") or "Channel.Device"
 * @param tags    single tags as full Kepware paths ("Channel.Device.Group.Tag")
 */
public record GatewayProvisionRequest(
        @NotBlank String name,
        String description,
        PublishMode publishMode,
        @Positive Integer publishRateMs,
        List<String> devices,
        List<String> tags
) {
    @AssertTrue(message = "devices or tags must list at least one entry")
    public boolean isSelectionPresent() {
        return (devices != null && !devices.isEmpty()) || (tags != null && !tags.isEmpty());
    }

    public PublishMode resolvedPublishMode() {
        return publishMode == null ? PublishMode.CYCLE : publishMode;
    }
}
