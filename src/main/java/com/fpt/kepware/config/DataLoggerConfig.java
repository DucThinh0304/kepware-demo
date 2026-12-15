package com.fpt.kepware.config;

import com.fpt.kepware.service.DeviceSnapshotCache;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Provides the dedicated snapshot cache for {@link com.fpt.kepware.service.TelemetryIngestor},
 * kept strictly isolated from the live-view MQTT {@link DeviceSnapshotCache}.
 */
@Configuration
public class DataLoggerConfig {

    @Bean("ingestorSnapshotCache")
    public DeviceSnapshotCache ingestorSnapshotCache() {
        return new DeviceSnapshotCache();
    }
}
