package com.fpt.kepware.service;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.atomic.AtomicLong;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fpt.kepware.config.TelemetryProperties;
import com.fpt.kepware.dto.DeviceSnapshotResponse;
import com.fpt.kepware.dto.PublishMode;
import com.fpt.kepware.service.DeviceSnapshotCache.MergeResult;
import com.fpt.kepware.service.InfluxDbTelemetryService.SnapshotRow;
import com.fpt.kepware.service.KepwarePayloadParser.DeviceKey;
import com.fpt.kepware.service.KepwarePayloadParser.ParsedPayload;
import com.fpt.kepware.service.KepwarePayloadParser.TagReading;
import com.fpt.kepware.service.alert.AlertEvaluationService;
import com.fpt.kepware.service.onboarding.DeviceRegistryCache;
import com.fpt.kepware.service.onboarding.DeviceRegistryCache.RegisteredDeviceMeta;

import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

/**
 * Processes incoming Kepware/ThingWorx MQTT messages, merges partial ON_CHANGE updates into each
 * device's full tag snapshot (newest-wins by tag event time), writes complete multi-tag data points
 * to InfluxDB, dead-letters unparseable raw payloads, and evaluates alert rules.
 */
@Service
public class TelemetryProcessingService {

    private static final Logger log = LoggerFactory.getLogger(TelemetryProcessingService.class);
    /** Comma-separated tag names reported bad-quality in this row; absent when every tag is good. */
    public static final String BAD_QUALITY_FIELD = "bad_quality_tags";
    private static final ObjectMapper DLQ_JSON = new ObjectMapper();

    private final KepwarePayloadParser parser;
    private final DeviceSnapshotCache snapshotCache;
    private final InfluxDbTelemetryService influxDb;
    private final TelemetryProperties props;
    private final AlertEvaluationService alertEvaluationService;
    private final DeviceRegistryCache deviceRegistryCache;
    private final Path rawDeadLetterFile;

    private final AtomicLong messagesReceived = new AtomicLong();
    private final AtomicLong skippedIncomplete = new AtomicLong();
    private final AtomicLong rawDeadLettered = new AtomicLong();
    private final AtomicLong lastEventTimestampMs = new AtomicLong();
    private final AtomicLong lastProcessedAtMs = new AtomicLong();

    public TelemetryProcessingService(
            KepwarePayloadParser parser,
            DeviceSnapshotCache snapshotCache,
            InfluxDbTelemetryService influxDb,
            TelemetryProperties props) {
        this(parser, snapshotCache, influxDb, props, null, null);
    }

    public TelemetryProcessingService(
            KepwarePayloadParser parser,
            DeviceSnapshotCache snapshotCache,
            InfluxDbTelemetryService influxDb,
            TelemetryProperties props,
            @Nullable AlertEvaluationService alertEvaluationService) {
        this(parser, snapshotCache, influxDb, props, alertEvaluationService, null);
    }

    @Autowired
    public TelemetryProcessingService(
            KepwarePayloadParser parser,
            DeviceSnapshotCache snapshotCache,
            InfluxDbTelemetryService influxDb,
            TelemetryProperties props,
            @Nullable AlertEvaluationService alertEvaluationService,
            @Nullable DeviceRegistryCache deviceRegistryCache) {
        this.parser = parser;
        this.snapshotCache = snapshotCache;
        this.influxDb = influxDb;
        this.props = props;
        this.alertEvaluationService = alertEvaluationService;
        this.deviceRegistryCache = deviceRegistryCache;
        this.rawDeadLetterFile = Path.of(props.resolvedRawDeadLetterFile());
    }

    public void processMessage(String topic, PublishMode mode, String rawPayload) {
        processMessage(topic, mode, rawPayload, () -> { });
    }

    /**
     * @param ack acknowledges the MQTT message; it is handed to the writer with this message's rows and
     *            runs only after they are stored, so a crash before that means the broker redelivers.
     */
    public void processMessage(String topic, PublishMode mode, String rawPayload, Runnable ack) {
        messagesReceived.incrementAndGet();
        List<SnapshotRow> rows = new ArrayList<>();
        List<PendingEvaluation> evaluations = new ArrayList<>();
        boolean shouldAck = true;
        try {
            collectRows(topic, mode, rawPayload, rows, evaluations);
        } catch (UncheckedIOException dlqIoFailure) {
            // Raw dead-letter could not be written: never acknowledge so the broker redelivers.
            shouldAck = false;
            throw dlqIoFailure;
        } finally {
            if (shouldAck) {
                // Every message goes to the writer, even with no rows, so acks keep MQTT arrival order.
                influxDb.writeSnapshots(mode, rows, ack);
            }
        }

        if (alertEvaluationService != null) {
            for (PendingEvaluation pending : evaluations) {
                try {
                    alertEvaluationService.evaluate(
                            pending.deviceKey(), mode, pending.transition().currentTags(),
                            pending.transition().previousTags(), pending.timestampMs(),
                            pending.transition().badQualityTags());
                } catch (Exception e) {
                    log.error("Alert evaluation failed for device {}: {}",
                            pending.deviceKey().fullName(), e.getMessage());
                }
            }
        }
    }

    private void collectRows(
            String topic, PublishMode mode, String rawPayload,
            List<SnapshotRow> rows, List<PendingEvaluation> evaluations) {
        ParsedPayload parsed;
        try {
            parsed = parser.parse(rawPayload);
        } catch (RuntimeException e) {
            log.warn("Failed to parse MQTT message on topic {}: {}", topic, e.getMessage());
            writeRawDeadLetter(topic, mode, rawPayload, e.getMessage());
            return;
        }

        if (parsed.readingsByDevice().isEmpty()) {
            log.debug("No valid tag readings found in MQTT message on topic {}", topic);
            writeRawDeadLetter(topic, mode, rawPayload, "Payload contained no valid tag readings");
            return;
        }

        lastEventTimestampMs.set(parsed.batchTimestampMs());
        lastProcessedAtMs.set(System.currentTimeMillis());

        for (Map.Entry<DeviceKey, List<TagReading>> entry : parsed.readingsByDevice().entrySet()) {
            DeviceKey deviceKey = entry.getKey();
            List<TagReading> incoming = entry.getValue();

            MergeResult transition =
                    snapshotCache.mergeAndGetTransition(deviceKey, incoming, parsed.batchTimestampMs());

            if (transition.staleReplay()) {
                // Historical replay older than current live state: write incoming values directly to InfluxDB
                // at their historical timestamp without overwriting newer snapshot cache or triggering alerts.
                Map<String, Object> replayFields = buildIncomingFields(incoming);
                if (!replayFields.isEmpty()) {
                    RegisteredDeviceMeta registeredMeta = deviceRegistryCache != null
                            ? deviceRegistryCache.findByDeviceKey(deviceKey).orElse(null)
                            : null;
                    rows.add(new SnapshotRow(deviceKey, replayFields, parsed.batchTimestampMs(), registeredMeta));
                }
                continue;
            }

            Map<String, Object> fullSnapshot = transition.currentTags();
            Set<String> badTags = transition.badQualityTags();
            RegisteredDeviceMeta registeredMeta = deviceRegistryCache != null
                    ? deviceRegistryCache.findByDeviceKey(deviceKey).orElse(null)
                    : null;
            int expectedTags = registeredMeta != null
                    ? registeredMeta.expectedTagCount()
                    : props.expectedTagsPerDevice();

            // A bad-quality tag is "known but unusable": it counts toward completeness so one failed
            // sensor does not stop the whole device from being written.
            int knownTags = fullSnapshot.size() + badTags.size();
            if (props.requireCompleteSnapshot() && knownTags < expectedTags) {
                skippedIncomplete.incrementAndGet();
                log.info("Buffering snapshot for {} (mode={}, arrived={}, cached={}/{})",
                        deviceKey.fullName(), mode, incoming.size(), knownTags, expectedTags);
                continue;
            }

            Map<String, Object> fields = fullSnapshot;
            if (!badTags.isEmpty()) {
                fields = new LinkedHashMap<>(fullSnapshot);
                fields.put(BAD_QUALITY_FIELD, String.join(",", new TreeSet<>(badTags)));
            }
            rows.add(new SnapshotRow(deviceKey, fields, parsed.batchTimestampMs(), registeredMeta));
            evaluations.add(new PendingEvaluation(deviceKey, transition, parsed.batchTimestampMs()));
        }
    }

    private static Map<String, Object> buildIncomingFields(List<TagReading> incoming) {
        Map<String, Object> fields = new LinkedHashMap<>();
        Set<String> bad = new TreeSet<>();
        for (TagReading r : incoming) {
            if (r.goodQuality()) {
                fields.put(r.tagName(), r.value());
            } else {
                bad.add(r.tagName());
            }
        }
        if (!bad.isEmpty()) {
            fields.put(BAD_QUALITY_FIELD, String.join(",", bad));
        }
        return fields;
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

    private record PendingEvaluation(DeviceKey deviceKey, MergeResult transition, long timestampMs) {
    }

    public List<DeviceSnapshotResponse> getSnapshots() {
        return snapshotCache.getAllSnapshots(key -> deviceRegistryCache != null
                ? deviceRegistryCache.findByDeviceKey(key)
                        .map(RegisteredDeviceMeta::expectedTagCount)
                        .orElse(props.expectedTagsPerDevice())
                : props.expectedTagsPerDevice());
    }

    public void clearSnapshots() {
        snapshotCache.clear();
    }

    public long getMessagesReceived() {
        return messagesReceived.get();
    }

    public long getSkippedIncomplete() {
        return skippedIncomplete.get();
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
