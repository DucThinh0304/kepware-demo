package com.fpt.kepware.config;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.ConstructorBinding;

/**
 * Failure-injection configuration for the data-loss demo (disabled by default).
 */
@ConfigurationProperties(prefix = "demo")
public record DemoProperties(
        String crashPoint
) {
    @ConstructorBinding
    public DemoProperties {
        if (crashPoint == null) {
            crashPoint = "";
        }
    }

    public static DemoProperties defaults() {
        return new DemoProperties("");
    }
}
