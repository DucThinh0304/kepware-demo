package com.fpt.kepware.service;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import com.fpt.kepware.entity.OnboardedDeviceEntity;
import com.fpt.kepware.repository.OnboardedDeviceRepository;
import com.fpt.kepware.service.KepwarePayloadParser.DeviceKey;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Component;

/**
 * Hydrates {@link DeviceSnapshotCache} on startup from each onboarded device's latest InfluxDB 3 row
 * so partial {@code ON_CHANGE} payloads are not skipped during cold start after a Spring restart.
 */
@Component
public class DeviceSnapshotHydrator {

    private static final Logger log = LoggerFactory.getLogger(DeviceSnapshotHydrator.class);
    private static final Set<String> METADATA_COLUMNS = Set.of(
            "time", "channel", "device", "publish_mode",
            "serial_number", "device_type", "device_name", TelemetryProcessingService.BAD_QUALITY_FIELD);

    private final InfluxDbTelemetryService influxDb;
    private final OnboardedDeviceRepository deviceRepository;
    private final DeviceSnapshotCache snapshotCache;

    public DeviceSnapshotHydrator(
            InfluxDbTelemetryService influxDb,
            OnboardedDeviceRepository deviceRepository,
            DeviceSnapshotCache snapshotCache) {
        this.influxDb = influxDb;
        this.deviceRepository = deviceRepository;
        this.snapshotCache = snapshotCache;
    }

    @EventListener(ApplicationReadyEvent.class)
    public void hydrateOnStartup() {
        if (!influxDb.isEnabled() || influxDb.getClient() == null) {
            return;
        }
        List<OnboardedDeviceEntity> devices;
        try {
            devices = deviceRepository.findAll();
        } catch (Exception e) {
            log.warn("Could not list onboarded devices for snapshot hydration: {}", e.getMessage());
            return;
        }
        int hydratedCount = 0;
        for (OnboardedDeviceEntity device : devices) {
            if (hydrateDevice(device.getKepwareChannel(), device.getKepwareDevice())) {
                hydratedCount++;
            }
        }
        if (hydratedCount > 0) {
            log.info("Hydrated DeviceSnapshotCache for {} onboarded device(s) from InfluxDB 3", hydratedCount);
        }
    }

    boolean hydrateDevice(String channel, String device) {
        if (channel == null || channel.isBlank() || device == null || device.isBlank()) {
            return false;
        }
        try {
            List<Map<String, Object>> rows = influxDb.queryRecent(
                    channel, device, null, "-24h", null, null, 1);
            if (rows.isEmpty()) {
                return false;
            }
            Map<String, Object> latest = rows.getFirst();
            Instant rowTime = parseRowTime(latest.get("time"));
            Map<String, Object> tagValues = new LinkedHashMap<>();
            for (Map.Entry<String, Object> entry : latest.entrySet()) {
                if (!METADATA_COLUMNS.contains(entry.getKey()) && entry.getValue() != null) {
                    tagValues.put(entry.getKey(), entry.getValue());
                }
            }
            if (tagValues.isEmpty()) {
                return false;
            }
            snapshotCache.hydrate(new DeviceKey(channel, device), tagValues, rowTime);
            return true;
        } catch (Exception e) {
            log.warn("Could not hydrate snapshot for {}.{}: {}", channel, device, e.getMessage());
            return false;
        }
    }

    private static Instant parseRowTime(Object rawTime) {
        if (rawTime instanceof Instant instant) {
            return instant;
        }
        if (rawTime != null) {
            try {
                return Instant.parse(rawTime.toString());
            } catch (Exception ignored) {
                return Instant.EPOCH;
            }
        }
        return Instant.EPOCH;
    }
}
