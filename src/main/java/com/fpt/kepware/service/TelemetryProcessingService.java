package com.fpt.kepware.service;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fpt.kepware.config.TelemetryProperties;
import com.fpt.kepware.dto.DeviceSnapshotResponse;
import com.fpt.kepware.dto.PublishMode;
import com.fpt.kepware.service.KepwarePayloadParser.DeviceKey;
import com.fpt.kepware.service.KepwarePayloadParser.ParsedPayload;
import com.fpt.kepware.service.KepwarePayloadParser.TagReading;
import com.fpt.kepware.service.onboarding.DeviceRegistryCache;
import com.fpt.kepware.service.onboarding.DeviceRegistryCache.RegisteredDeviceMeta;

import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

/**
 * MQTT inbox for Kepware IoT Gateway (and ThingWorx-format) messages. Each message is parsed and stored as
 * {@code telemetry_landing} rows by {@link MqttLandingInbox}; the MQTT message is acked only after that
 * commit. It then updates the in-memory live-view cache. It never writes InfluxDB and never evaluates
 * alerts: {@link TelemetryIngestor} does both, for MQTT and DataLogger rows alike.
 */
@Service
public class TelemetryProcessingService {

    private static final Logger log = LoggerFactory.getLogger(TelemetryProcessingService.class);
    /** Comma-separated tag names reported bad-quality in this row; absent when every tag is good. */
    public static final String BAD_QUALITY_FIELD = "bad_quality_tags";
    private static final ObjectMapper DLQ_JSON = new ObjectMapper();

    private final KepwarePayloadParser parser;
    private final DeviceSnapshotCache snapshotCache;
    private final MqttLandingInbox inbox;
    private final TelemetryProperties props;
    private final @Nullable DeviceRegistryCache deviceRegistryCache;
    private final Path rawDeadLetterFile;

    private final AtomicLong messagesReceived = new AtomicLong();
    private final AtomicLong rawDeadLettered = new AtomicLong();
    private final AtomicLong lastEventTimestampMs = new AtomicLong();
    private final AtomicLong lastProcessedAtMs = new AtomicLong();

    public TelemetryProcessingService(
            KepwarePayloadParser parser,
            DeviceSnapshotCache snapshotCache,
            MqttLandingInbox inbox,
            TelemetryProperties props) {
        this(parser, snapshotCache, inbox, props, null);
    }

    @Autowired
    public TelemetryProcessingService(
            KepwarePayloadParser parser,
            DeviceSnapshotCache snapshotCache,
            MqttLandingInbox inbox,
            TelemetryProperties props,
            @Nullable DeviceRegistryCache deviceRegistryCache) {
        this.parser = parser;
        this.snapshotCache = snapshotCache;
        this.inbox = inbox;
        this.props = props;
        this.deviceRegistryCache = deviceRegistryCache;
        this.rawDeadLetterFile = Path.of(props.resolvedRawDeadLetterFile());
    }

    public void processMessage(String topic, PublishMode mode, String rawPayload) {
        processMessage(topic, mode, rawPayload, () -> { });
    }

    /**
     * @param ack acknowledges the MQTT message. It runs only after the message's landing rows are committed
     *            (or after an unparseable payload is saved to the raw dead-letter file). If neither happens,
     *            the message stays un-acked and the broker redelivers it.
     */
    public void processMessage(String topic, PublishMode mode, String rawPayload, Runnable ack) {
        messagesReceived.incrementAndGet();

        ParsedPayload parsed;
        try {
            parsed = parser.parse(rawPayload);
        } catch (RuntimeException e) {
            log.warn("Failed to parse MQTT message on topic {}: {}", topic, e.getMessage());
            // Throws UncheckedIOException if the file cannot be written: no ack, the broker redelivers.
            writeRawDeadLetter(topic, mode, rawPayload, e.getMessage());
            ack.run();
            return;
        }

        if (parsed.readingsByDevice().isEmpty()) {
            log.debug("No valid tag readings found in MQTT message on topic {}", topic);
            writeRawDeadLetter(topic, mode, rawPayload, "Payload contained no valid tag readings");
            ack.run();
            return;
        }

        if (!inbox.storeUntilCommitted(topic, parsed)) {
            return; // shutting down: leave it un-acked
        }
        ack.run();

        lastEventTimestampMs.set(parsed.batchTimestampMs());
        lastProcessedAtMs.set(System.currentTimeMillis());
        updateLiveView(parsed);
    }

    /** Live view only: newest-wins merge per device. Storage and alerts happen in TelemetryIngestor. */
    private void updateLiveView(ParsedPayload parsed) {
        for (Map.Entry<DeviceKey, List<TagReading>> entry : parsed.readingsByDevice().entrySet()) {
            try {
                snapshotCache.mergeAndGetTransition(entry.getKey(), entry.getValue(), parsed.batchTimestampMs());
            } catch (RuntimeException e) {
                log.warn("Live view update failed for {}: {}", entry.getKey().fullName(), e.getMessage());
            }
        }
    }

    private synchronized void writeRawDeadLetter(String topic, PublishMode mode, String rawPayload, String error) {
        Map<String, Object> record = new LinkedHashMap<>();
        record.put("receivedAt", Instant.now().toString());
        record.put("topic", topic);
        record.put("mode", mode != null ? mode.name() : "UNKNOWN");
        record.put("error", error != null ? error : "unknown");
        record.put("rawPayload", rawPayload);
        try {
            Path parent = rawDeadLetterFile.toAbsolutePath().getParent();
            if (parent != null) {
                Files.createDirectories(parent);
            }
            String line = DLQ_JSON.writeValueAsString(record) + System.lineSeparator();
            Files.writeString(rawDeadLetterFile, line, StandardCharsets.UTF_8,
                    StandardOpenOption.CREATE, StandardOpenOption.APPEND);
            rawDeadLettered.incrementAndGet();
        } catch (IOException io) {
            throw new UncheckedIOException("Cannot write raw MQTT dead-letter file " + rawDeadLetterFile, io);
        }
    }

    public List<DeviceSnapshotResponse> getSnapshots() {
        return snapshotCache.getAllSnapshots(key -> deviceRegistryCache != null
                ? deviceRegistryCache.findByDeviceKey(key)
                        .map(RegisteredDeviceMeta::expectedTagCount)
                        .orElse(props.expectedTagsPerDevice())
                : props.expectedTagsPerDevice());
    }

    /** Called on shutdown before the MQTT client closes: a message waiting for PostgreSQL stays un-acked. */
    public void stopRetrying() {
        inbox.stop();
    }

    public void clearSnapshots() {
        snapshotCache.clear();
    }

    public long getMessagesReceived() {
        return messagesReceived.get();
    }

    public long getRawDeadLettered() {
        return rawDeadLettered.get();
    }

    /** Processing lag (ms) between latest received message event timestamp and local processing time. */
    public long getSyncLagMs() {
        long eventTs = lastEventTimestampMs.get();
        long processedAt = lastProcessedAtMs.get();
        if (eventTs <= 0 || processedAt <= 0) {
            return 0L;
        }
        return Math.max(0L, processedAt - eventTs);
    }
}
