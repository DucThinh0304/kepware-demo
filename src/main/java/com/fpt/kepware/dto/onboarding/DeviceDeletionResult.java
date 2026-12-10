package com.fpt.kepware.dto.onboarding;

import java.util.List;

public record DeviceDeletionResult(
        String serialNumber,
        String deviceType,
        String deviceName,
        String kepwareChannel,
        String kepwareDevice,
        String kepwareMqttAgent,
        boolean deleteFromKepware,
        boolean kepwareChannelDeleted,
        List<String> deletedIotItems,
        List<String> warnings
) {
}
