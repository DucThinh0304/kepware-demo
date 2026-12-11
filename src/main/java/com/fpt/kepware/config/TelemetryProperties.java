package com.fpt.kepware.config;

import org.jspecify.annotations.Nullable;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.ConstructorBinding;

@ConfigurationProperties(prefix = "telemetry")
public record TelemetryProperties(
        int expectedTagsPerDevice,
        boolean requireCompleteSnapshot,
        @Nullable String rawDeadLetterFile
) {
    public static final String DEFAULT_RAW_DEAD_LETTER_FILE = "./dead-letter/raw-mqtt.log";

    @ConstructorBinding
    public TelemetryProperties(
            int expectedTagsPerDevice,
            boolean requireCompleteSnapshot,
            @Nullable String rawDeadLetterFile) {
        this.expectedTagsPerDevice = expectedTagsPerDevice;
        this.requireCompleteSnapshot = requireCompleteSnapshot;
        this.rawDeadLetterFile = rawDeadLetterFile;
    }

    public TelemetryProperties(int expectedTagsPerDevice, boolean requireCompleteSnapshot) {
        this(expectedTagsPerDevice, requireCompleteSnapshot, DEFAULT_RAW_DEAD_LETTER_FILE);
    }

    public String resolvedRawDeadLetterFile() {
        return rawDeadLetterFile != null && !rawDeadLetterFile.isBlank()
                ? rawDeadLetterFile
                : DEFAULT_RAW_DEAD_LETTER_FILE;
    }
}
