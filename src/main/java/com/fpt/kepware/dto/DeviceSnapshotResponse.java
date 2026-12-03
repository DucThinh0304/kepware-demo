package com.fpt.kepware.dto;

import java.time.Instant;
import java.util.Map;

/** Current last-known-value snapshot of all tags belonging to a device. */
public record DeviceSnapshotResponse(
        String channel,
        String device,
        int tagCount,
        int expectedTags,
        boolean complete,
        Instant lastUpdatedAt,
        Map<String, Object> tags
) {
}
