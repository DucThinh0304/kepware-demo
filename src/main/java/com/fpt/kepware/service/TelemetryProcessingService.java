package com.fpt.kepware.service;

import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

import com.fpt.kepware.config.TelemetryProperties;
import com.fpt.kepware.dto.DeviceSnapshotResponse;
import com.fpt.kepware.dto.PublishMode;
import com.fpt.kepware.service.DeviceSnapshotCache.MergeResult;
import com.fpt.kepware.service.KepwarePayloadParser.DeviceKey;
import com.fpt.kepware.service.KepwarePayloadParser.ParsedPayload;
import com.fpt.kepware.service.KepwarePayloadParser.TagReading;
import com.fpt.kepware.service.alert.AlertEvaluationService;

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

    private final KepwarePayloadParser parser;
    private final DeviceSnapshotCache snapshotCache;
    private final InfluxDbTelemetryService influxDb;
    private final TelemetryProperties props;
    private final AlertEvaluationService alertEvaluationService;

    private final AtomicLong messagesReceived = new AtomicLong();
    private final AtomicLong skippedIncomplete = new AtomicLong();

    public TelemetryProcessingService(
            KepwarePayloadParser parser,
            DeviceSnapshotCache snapshotCache,
            InfluxDbTelemetryService influxDb,
            TelemetryProperties props) {
        this(parser, snapshotCache, influxDb, props, null);
    }

    @Autowired
    public TelemetryProcessingService(
            KepwarePayloadParser parser,
            DeviceSnapshotCache snapshotCache,
            InfluxDbTelemetryService influxDb,
            TelemetryProperties props,
            @Nullable AlertEvaluationService alertEvaluationService) {
        this.parser = parser;
        this.snapshotCache = snapshotCache;
        this.influxDb = influxDb;
        this.props = props;
        this.alertEvaluationService = alertEvaluationService;
    }

    public void processMessage(String topic, PublishMode mode, String rawPayload) {
        messagesReceived.incrementAndGet();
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

            if (props.requireCompleteSnapshot() && fullSnapshot.size() < props.expectedTagsPerDevice()) {
                skippedIncomplete.incrementAndGet();
                log.info("Buffering snapshot for {} (mode={}, arrived={}, cached={}/{})",
                        deviceKey.fullName(), mode, incoming.size(),
                        fullSnapshot.size(), props.expectedTagsPerDevice());
                continue;
            }

            log.debug("Writing snapshot for {} (mode={}, arrived={}, totalFields={})",
                    deviceKey.fullName(), mode, incoming.size(), fullSnapshot.size());
            influxDb.writeSnapshot(deviceKey, mode, fullSnapshot, parsed.batchTimestampMs());

            if (alertEvaluationService != null) {
                try {
                    alertEvaluationService.evaluate(
                            deviceKey, mode, fullSnapshot, transition.previousTags(), parsed.batchTimestampMs());
                } catch (Exception e) {
                    log.error("Alert evaluation failed for device {}: {}", deviceKey.fullName(), e.getMessage());
                }
            }
        }
    }

    public List<DeviceSnapshotResponse> getSnapshots() {
        return snapshotCache.getAllSnapshots(props.expectedTagsPerDevice());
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
