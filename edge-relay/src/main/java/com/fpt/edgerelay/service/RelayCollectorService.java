package com.fpt.edgerelay.service;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fpt.edgerelay.config.EdgeRelayProperties;
import com.fpt.edgerelay.dto.RelayDeviceRequest;
import com.fpt.edgerelay.dto.RelayHistoryItem;
import com.fpt.edgerelay.dto.TagValueReading;
import com.fpt.edgerelay.entity.RelayDeviceEntity;
import com.fpt.edgerelay.entity.RelayTelemetryEntity;
import com.fpt.edgerelay.repository.RelayDeviceRepository;
import com.fpt.edgerelay.repository.RelayTelemetryRepository;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

/**
 * Manages registered edge devices and polls Kepware over OPC-UA into {@code relay_telemetry_outbox}
 * with 7-30 day retention.
 */
@Service
public class RelayCollectorService {

    private static final Logger log = LoggerFactory.getLogger(RelayCollectorService.class);

    private final EdgeRelayProperties props;
    private final RelayDeviceRepository deviceRepository;
    private final RelayTelemetryRepository telemetryRepository;
    private final EdgeOpcUaClient opcUaClient;
    private final ObjectMapper objectMapper;

    private final ConcurrentHashMap<String, Map<String, String>> lastOnChangeSignatures = new ConcurrentHashMap<>();
    private final AtomicLong pollsCompleted = new AtomicLong();
    private final AtomicLong rowsPersisted = new AtomicLong();
    private final AtomicLong pollErrors = new AtomicLong();

    public RelayCollectorService(
            EdgeRelayProperties props,
            RelayDeviceRepository deviceRepository,
            RelayTelemetryRepository telemetryRepository,
            EdgeOpcUaClient opcUaClient,
            ObjectMapper objectMapper) {
        this.props = props;
        this.deviceRepository = deviceRepository;
        this.telemetryRepository = telemetryRepository;
        this.opcUaClient = opcUaClient;
        this.objectMapper = objectMapper;
    }

    public RelayDeviceEntity upsertDevice(RelayDeviceRequest req) {
        if (req == null || isBlank(req.serialNumber()) || isBlank(req.channel()) || isBlank(req.device())) {
            throw new IllegalArgumentException("serialNumber, channel, and device are required");
        }
        String tagsCsv = req.tags() == null
                ? ""
                : String.join(",", req.tags().stream().filter(t -> t != null && !t.isBlank()).map(String::trim).toList());

        RelayDeviceEntity entity = deviceRepository.findById(req.serialNumber().trim())
                .orElseGet(RelayDeviceEntity::new);
        entity.setSerialNumber(req.serialNumber().trim());
        entity.setChannel(req.channel().trim());
        entity.setDevice(req.device().trim());
        entity.setTagGroup(isBlank(req.tagGroup()) ? "Monitored" : req.tagGroup().trim());
        entity.setPublishMode(isBlank(req.publishMode()) ? "CYCLE" : req.publishMode().trim().toUpperCase());
        entity.setTagsCsv(tagsCsv);
        entity.setEnabled(req.enabled() == null || req.enabled());
        entity.setUpdatedAt(Instant.now());
        RelayDeviceEntity saved = deviceRepository.save(entity);
        lastOnChangeSignatures.remove(saved.getChannel() + "." + saved.getDevice());
        log.info("Registered relay device {} ({}.{}, mode={}, tags={})",
                saved.getSerialNumber(), saved.getChannel(), saved.getDevice(), saved.getPublishMode(), tagsCsv);
        return saved;
    }

    public boolean deleteDevice(String serialNumber) {
        if (isBlank(serialNumber)) {
            return false;
        }
        String id = serialNumber.trim();
        return deviceRepository.findById(id).map(entity -> {
            lastOnChangeSignatures.remove(entity.getChannel() + "." + entity.getDevice());
            deviceRepository.delete(entity);
            log.info("Removed relay device {}", id);
            return true;
        }).orElse(false);
    }

    public List<RelayDeviceEntity> listDevices() {
        return deviceRepository.findAll();
    }

    public List<RelayHistoryItem> queryHistory(String channel, String device, Instant start, Instant stop) {
        return telemetryRepository
                .findByChannelAndDeviceAndEventTimestampBetweenOrderByEventTimestampAsc(channel, device, start, stop)
                .stream()
                .map(r -> new RelayHistoryItem(
                        r.getId(), r.getDbInsertTime(), r.getEventTimestamp(),
                        r.getChannel(), r.getDevice(), r.getPublishMode(), r.getPayloadJson()))
                .toList();
    }

    @Scheduled(fixedDelayString = "${edge-relay.poll-interval-ms:1000}")
    public void scheduledPoll() {
        if (!props.opcuaEnabled()) {
            return;
        }
        pollOnce();
    }

    public int pollOnce() {
        List<RelayDeviceEntity> devices = deviceRepository.findByEnabledTrueOrderBySerialNumberAsc();
        int persisted = 0;
        for (RelayDeviceEntity device : devices) {
            if (pollDevice(device)) {
                persisted++;
            }
        }
        pollsCompleted.incrementAndGet();
        return persisted;
    }

    private boolean pollDevice(RelayDeviceEntity device) {
        List<String> tags = parseTags(device.getTagsCsv());
        if (tags.isEmpty()) {
            return false;
        }
        List<String> paths = new ArrayList<>(tags.size());
        for (String tag : tags) {
            String group = device.getTagGroup();
            if (isBlank(group)) {
                paths.add(device.getChannel() + "." + device.getDevice() + "." + tag);
            } else {
                paths.add(device.getChannel() + "." + device.getDevice() + "." + group + "." + tag);
            }
        }

        List<TagValueReading> readings;
        try {
            readings = opcUaClient.readTags(paths);
        } catch (Exception e) {
            pollErrors.incrementAndGet();
            log.warn("OPC-UA poll failed for {}.{}: {}", device.getChannel(), device.getDevice(), e.getMessage());
            return false;
        }

        if (readings == null || readings.isEmpty()) {
            return false;
        }

        Instant latestTs = null;
        Instant fallbackNow = Instant.now();
        Map<String, Object> properties = new LinkedHashMap<>();
        Map<String, String> signatures = new LinkedHashMap<>();

        for (TagValueReading reading : readings) {
            Instant ts = reading.timestamp() != null ? reading.timestamp() : fallbackNow;
            if (latestTs == null || ts.isAfter(latestTs)) {
                latestTs = ts;
            }
            Object normalized = normalizeValue(reading.value());
            if (normalized == null && reading.good()) {
                continue;
            }
            Map<String, Object> entry = new LinkedHashMap<>();
            entry.put("v", normalized);
            entry.put("q", reading.good());
            entry.put("t", ts.toEpochMilli());
            properties.put(reading.tagName(), entry);
            signatures.put(reading.tagName(), reading.good() + ":" + Objects.toString(normalized, "null"));
        }

        if (properties.isEmpty()) {
            return false;
        }

        String deviceKey = device.getChannel() + "." + device.getDevice();
        if ("ON_CHANGE".equalsIgnoreCase(device.getPublishMode())) {
            Map<String, String> prev = lastOnChangeSignatures.put(deviceKey, Map.copyOf(signatures));
            if (prev != null && prev.equals(signatures)) {
                return false;
            }
        }

        Instant eventTs = latestTs != null ? latestTs : fallbackNow;
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("thingName", deviceKey);
        payload.put("channel", device.getChannel());
        payload.put("device", device.getDevice());
        payload.put("timestamp", eventTs.toEpochMilli());
        payload.put("properties", properties);

        try {
            RelayTelemetryEntity row = new RelayTelemetryEntity();
            row.setDbInsertTime(Instant.now());
            row.setEventTimestamp(eventTs);
            row.setChannel(device.getChannel());
            row.setDevice(device.getDevice());
            row.setPublishMode(isBlank(device.getPublishMode()) ? "CYCLE" : device.getPublishMode().toUpperCase());
            row.setPayloadJson(objectMapper.writeValueAsString(payload));
            telemetryRepository.save(row);
            rowsPersisted.incrementAndGet();
            return true;
        } catch (Exception e) {
            pollErrors.incrementAndGet();
            log.error("Failed persisting relay telemetry for {}: {}", deviceKey, e.getMessage());
            return false;
        }
    }

    @Scheduled(fixedDelay = 3_600_000L)
    public void scheduledPrune() {
        pruneExpiredRows();
    }

    public long pruneExpiredRows() {
        Instant cutoff = Instant.now().minus(props.retentionDays(), ChronoUnit.DAYS);
        long deleted = telemetryRepository.deleteByDbInsertTimeBefore(cutoff);
        if (deleted > 0) {
            log.info("Pruned {} relay_telemetry_outbox row(s) older than {} day(s)", deleted, props.retentionDays());
        }
        return deleted;
    }

    private static List<String> parseTags(String csv) {
        if (isBlank(csv)) {
            return List.of();
        }
        return Arrays.stream(csv.split(","))
                .map(String::trim)
                .filter(s -> !s.isEmpty())
                .toList();
    }

    private static Object normalizeValue(Object value) {
        return (value instanceof Number n) ? n.doubleValue() : value;
    }

    private static boolean isBlank(String s) {
        return s == null || s.isBlank();
    }

    public long getPollsCompleted() {
        return pollsCompleted.get();
    }

    public long getRowsPersisted() {
        return rowsPersisted.get();
    }

    public long getPollErrors() {
        return pollErrors.get();
    }
}
