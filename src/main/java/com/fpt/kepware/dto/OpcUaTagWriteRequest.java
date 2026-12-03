package com.fpt.kepware.dto;

import jakarta.validation.constraints.NotNull;

/**
 * Write request for an OPC-UA tag.
 * Specify either {@code nodeId} (e.g. "ns=2;s=DemoChannel.Device1.Sensors.Tag04_MotorSpeed")
 * OR {@code channel} + {@code device} + {@code tag}. {@code dataType} is optional (auto-detected).
 */
public record OpcUaTagWriteRequest(
        String nodeId,
        String channel,
        String device,
        String tag,
        @NotNull Object value,
        String dataType
) {
}
