package com.fpt.kepware.config;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.ConstructorBinding;

/**
 * Configuration for scheduled InfluxDB gap detection and automated backfill from relay history.
 */
@ConfigurationProperties(prefix = "durability")
public record DurabilityProperties(
        GapCheck gapCheck
) {
    @ConstructorBinding
    public DurabilityProperties {
        if (gapCheck == null) {
            gapCheck = GapCheck.defaults();
        }
    }

    public static DurabilityProperties defaults() {
        return new DurabilityProperties(GapCheck.defaults());
    }

    public record GapCheck(
            boolean enabled,
            long intervalMs,
            int lookbackMinutes,
            long maxAllowedGapSeconds,
            boolean autoBackfill
    ) {
        @ConstructorBinding
        public GapCheck {
            if (intervalMs <= 0) {
                intervalMs = 60_000L;
            }
            if (lookbackMinutes <= 0) {
                lookbackMinutes = 15;
            }
            if (maxAllowedGapSeconds <= 0) {
                maxAllowedGapSeconds = 3L;
            }
        }

        public static GapCheck defaults() {
            return new GapCheck(false, 60_000L, 15, 3L, true);
        }
    }
}
