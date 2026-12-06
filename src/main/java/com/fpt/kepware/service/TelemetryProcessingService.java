package com.fpt.kepware.service;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.atomic.AtomicLong;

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
 * Processes incoming Kepware MQTT messages, merges partial ON_CHANGE updates into each device's
 * full tag snapshot, writes complete multi-tag data points to InfluxDB, and evaluates alert rules.
 */
@Service
public class TelemetryProcessingService {

    private static final Logger log = LoggerFactory.getLogger(TelemetryProcessingService.class);
    /** Comma-separated tag names reported bad-quality in this row; absent when every tag is good. */
    public static final String BAD_QUALITY_FIELD = "bad_quality_tags";

    private final KepwarePayloadParser parser;
    private final DeviceSnapshotCache snapshotCache;
    private final InfluxDbTelemetryService influxDb;
    private final TelemetryProperties props;
    private final AlertEvaluationService alertEvaluationService;
    private final DeviceRegistryCache deviceRegistryCache;

    private final AtomicLong messagesReceived = new AtomicLong();
    private final AtomicLong skippedIncomplete = new AtomicLong();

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
        try {
            collectRows(topic, mode, rawPayload, rows, evaluations);
        } finally {
            // Every message goes to the writer, even with no rows, so acks keep MQTT arrival order.
            influxDb.writeSnapshots(mode, rows, ack);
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
        } catch (IllegalArgumentException e) {
            log.warn("Failed to parse MQTT message on topic {}: {}", topic, e.getMessage());
            return;
        }

        if (parsed.readingsByDevice().isEmpty()) {
            log.debug("No valid tag readings found in MQTT message on topic {}", topic);
            return;
        }

        for (Map.Entry<DeviceKey, List<TagReading>> entry : parsed.readingsByDevice().entrySet()) {
            DeviceKey deviceKey = entry.getKey();
            List<TagReading> incoming = entry.getValue();

            MergeResult transition =
                    snapshotCache.mergeAndGetTransition(deviceKey, incoming, parsed.batchTimestampMs());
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
}
