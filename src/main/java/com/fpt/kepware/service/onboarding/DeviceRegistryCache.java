package com.fpt.kepware.service.onboarding;

import java.util.List;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

import com.fpt.kepware.dto.PublishMode;
import com.fpt.kepware.entity.OnboardedDeviceEntity;
import com.fpt.kepware.entity.OnboardedMonitorEntity;
import com.fpt.kepware.repository.OnboardedDeviceRepository;
import com.fpt.kepware.service.KepwarePayloadParser.DeviceKey;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Component;

/**
 * Lock-free in-memory lookup index mapping Kepware {@link DeviceKey} ({@code channel.device})
 * to client business metadata ({@code serialNumber}, {@code deviceType}, {@code deviceName})
 * and the device's expected tag count.
 *
 * <p>Hydrated from PostgreSQL on startup and updated immediately during CSV onboarding so
 * {@link com.fpt.kepware.service.TelemetryProcessingService} never blocks devices with fewer
 * monitored metrics than the global {@code telemetry.expected-tags-per-device} default and
 * enriches every InfluxDB 3 point with business tags.
 */
@Component
public class DeviceRegistryCache {

    private static final Logger log = LoggerFactory.getLogger(DeviceRegistryCache.class);

    public record RegisteredDeviceMeta(
            String serialNumber,
            String deviceType,
            String deviceName,
            int expectedTagCount,
            PublishMode publishMode
    ) {
        public RegisteredDeviceMeta(
                String serialNumber,
                String deviceType,
                String deviceName,
                int expectedTagCount) {
            this(serialNumber, deviceType, deviceName, expectedTagCount, PublishMode.ON_CHANGE);
        }
    }

    private final OnboardedDeviceRepository repository;
    private final ConcurrentHashMap<DeviceKey, RegisteredDeviceMeta> byDeviceKey = new ConcurrentHashMap<>();

    public DeviceRegistryCache(OnboardedDeviceRepository repository) {
        this.repository = repository;
    }

    @EventListener(ApplicationReadyEvent.class)
    public void hydrateOnStartup() {
        try {
            List<OnboardedDeviceEntity> devices = repository.findAll();
            for (OnboardedDeviceEntity device : devices) {
                register(device);
            }
            if (!devices.isEmpty()) {
                log.info("Hydrated {} onboarded device(s) into DeviceRegistryCache", devices.size());
            }
        } catch (Exception e) {
            log.warn("Could not hydrate DeviceRegistryCache on startup: {}", e.getMessage());
        }
    }

    public void register(OnboardedDeviceEntity entity) {
        if (entity == null || entity.getKepwareChannel() == null || entity.getKepwareDevice() == null) {
            return;
        }
        int enabledMonitors = (int) entity.getMonitors().stream()
                .filter(OnboardedMonitorEntity::isEnabled)
                .count();
        register(
                new DeviceKey(entity.getKepwareChannel(), entity.getKepwareDevice()),
                new RegisteredDeviceMeta(
                        entity.getSerialNumber(),
                        entity.getDeviceType(),
                        entity.getDeviceName(),
                        Math.max(1, enabledMonitors),
                        entity.getPublishMode() != null ? entity.getPublishMode() : PublishMode.ON_CHANGE));
    }

    public void register(DeviceKey key, RegisteredDeviceMeta meta) {
        if (key != null && meta != null) {
            byDeviceKey.put(key, meta);
        }
    }

    public Optional<RegisteredDeviceMeta> findByDeviceKey(DeviceKey key) {
        if (key == null) {
            return Optional.empty();
        }
        return Optional.ofNullable(byDeviceKey.get(key));
    }

    public void unregister(DeviceKey key) {
        if (key != null) {
            byDeviceKey.remove(key);
        }
    }

    public int size() {
        return byDeviceKey.size();
    }

    public void clear() {
        byDeviceKey.clear();
    }
}
