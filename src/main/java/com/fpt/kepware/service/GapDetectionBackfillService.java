package com.fpt.kepware.service;

import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.regex.Pattern;

import com.fpt.kepware.config.DurabilityProperties;
import com.fpt.kepware.dto.PublishMode;
import com.fpt.kepware.service.InfluxDbTelemetryService.SnapshotRow;
import com.fpt.kepware.service.KepwarePayloadParser.DeviceKey;
import com.fpt.kepware.service.KepwarePayloadParser.ParsedPayload;
import com.fpt.kepware.service.KepwarePayloadParser.TagReading;
import com.fpt.kepware.service.UpstreamRelayClient.RelayHistoryRow;
import com.fpt.kepware.service.onboarding.DeviceRegistryCache;
import com.fpt.kepware.service.onboarding.DeviceRegistryCache.RegisteredDeviceMeta;

import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

/**
 * Scheduled InfluxDB 3 gap-detection job for {@code CYCLE} devices that inspects missing intervals
 * using {@code LAG(time)} and automatically backfills missing windows over REST from the standalone
 * {@code edge-relay} service.
 */
@Service
public class GapDetectionBackfillService {

    private static final Logger log = LoggerFactory.getLogger(GapDetectionBackfillService.class);
    private static final Pattern SAFE_IDENTIFIER = Pattern.compile("^[A-Za-z0-9_.-]+$");

    private final DurabilityProperties props;
    private final InfluxDbTelemetryService influxDb;
    private final UpstreamRelayClient upstreamRelayClient;
    private final KepwarePayloadParser parser;
    private final @Nullable DeviceRegistryCache registryCache;

    private final AtomicLong detectedGapsTotal = new AtomicLong();
    private final AtomicLong backfilledRowsTotal = new AtomicLong();
    private final AtomicLong checkRunsTotal = new AtomicLong();
    private final AtomicReference<Instant> lastRunAt = new AtomicReference<>();
    private final AtomicReference<String> lastError = new AtomicReference<>();

    public GapDetectionBackfillService(
            DurabilityProperties props,
            InfluxDbTelemetryService influxDb,
            UpstreamRelayClient upstreamRelayClient,
            KepwarePayloadParser parser,
            @Nullable DeviceRegistryCache registryCache) {
        this.props = props;
        this.influxDb = influxDb;
        this.upstreamRelayClient = upstreamRelayClient;
        this.parser = parser;
        this.registryCache = registryCache;
    }

    @Scheduled(fixedDelayString = "${durability.gap-check.interval-ms:60000}")
    public void scheduledGapCheck() {
        if (!props.gapCheck().enabled()) {
            return;
        }
        runGapCheckAndBackfill(props.gapCheck().lookbackMinutes(), props.gapCheck().autoBackfill());
    }

    public Map<String, Object> runGapCheckAndBackfill(int lookbackMinutes, boolean backfill) {
        int safeLookback = Math.max(1, Math.min(lookbackMinutes, 10_080));
        lastRunAt.set(Instant.now());
        checkRunsTotal.incrementAndGet();

        Map<String, Object> summary = new LinkedHashMap<>();
        summary.put("enabled", props.gapCheck().enabled());
        summary.put("lookbackMinutes", safeLookback);
        summary.put("maxAllowedGapSeconds", props.gapCheck().maxAllowedGapSeconds());

        if (!influxDb.isEnabled() || influxDb.getClient() == null) {
            summary.put("influxActive", false);
            summary.put("detectedGaps", 0);
            summary.put("backfilledRows", 0);
            summary.put("gaps", List.of());
            return summary;
        }

        String table = requireSafeIdentifier(influxDb.getTable());
        String sql = "SELECT channel, device, prev_time, time "
                + "FROM ("
                + "  SELECT channel, device, time, "
                + "         LAG(time) OVER (PARTITION BY channel, device ORDER BY time) AS prev_time "
                + "  FROM \"" + table + "\" "
                + "  WHERE publish_mode = 'CYCLE' AND time >= now() - INTERVAL '" + safeLookback + " minutes'"
                + ") t "
                + "WHERE prev_time IS NOT NULL AND time - prev_time > INTERVAL '"
                + props.gapCheck().maxAllowedGapSeconds() + " seconds' "
                + "ORDER BY time ASC";

        List<Map<String, Object>> gapRows;
        try {
            gapRows = influxDb.queryRawSql(sql, 500);
            lastError.set(null);
        } catch (Exception e) {
            if (isMissingTableError(e, table)) {
                lastError.set(null);
                summary.put("influxActive", true);
                summary.put("detectedGaps", 0);
                summary.put("backfilledRows", 0);
                summary.put("gaps", List.of());
                return summary;
            }
            lastError.set(e.getMessage());
            log.warn("Gap detection query failed: {}", e.getMessage());
            summary.put("influxActive", true);
            summary.put("error", e.getMessage());
            summary.put("detectedGaps", 0);
            summary.put("backfilledRows", 0);
            summary.put("gaps", List.of());
            return summary;
        }

        detectedGapsTotal.addAndGet(gapRows.size());
        int backfilledTotal = 0;
        List<Map<String, Object>> gapDetails = new ArrayList<>();

        for (Map<String, Object> gapRow : gapRows) {
            String channel = stringValue(gapRow.get("channel"));
            String device = stringValue(gapRow.get("device"));
            Instant prevTime = parseInstant(gapRow.get("prev_time"));
            Instant gapTime = parseInstant(gapRow.get("time"));

            int backfilledForGap = 0;
            if (backfill && channel != null && device != null && prevTime != null && gapTime != null) {
                backfilledForGap = backfillWindow(channel, device, prevTime, gapTime);
                backfilledTotal += backfilledForGap;
            }

            Map<String, Object> detail = new LinkedHashMap<>();
            detail.put("channel", channel);
            detail.put("device", device);
            detail.put("prevTime", prevTime != null ? prevTime.toString() : null);
            detail.put("time", gapTime != null ? gapTime.toString() : null);
            detail.put("backfilledRows", backfilledForGap);
            gapDetails.add(detail);
        }

        if (!gapRows.isEmpty()) {
            log.warn("Gap detection found {} CYCLE gap(s) in InfluxDB (backfilled {} row(s) from upstream relay)",
                    gapRows.size(), backfilledTotal);
        }

        summary.put("influxActive", true);
        summary.put("detectedGaps", gapRows.size());
        summary.put("backfilledRows", backfilledTotal);
        summary.put("gaps", gapDetails);
        return summary;
    }

    private int backfillWindow(String channel, String device, Instant startInclusive, Instant stopInclusive) {
        List<RelayHistoryRow> history;
        try {
            history = upstreamRelayClient.fetchHistory(channel, device, startInclusive, stopInclusive);
        } catch (Exception e) {
            log.warn("Failed fetching backfill window for {}.{} from upstream relay: {}",
                    channel, device, e.getMessage());
            return 0;
        }
        if (history.isEmpty()) {
            return 0;
        }

        List<SnapshotRow> rowsToWrite = new ArrayList<>(history.size());
        for (RelayHistoryRow row : history) {
            ParsedPayload parsed;
            try {
                parsed = parser.parse(row.payloadJson());
            } catch (Exception e) {
                continue;
            }
            for (Map.Entry<DeviceKey, List<TagReading>> entry : parsed.readingsByDevice().entrySet()) {
                Map<String, Object> fields = toFields(entry.getValue());
                if (fields.isEmpty()) {
                    continue;
                }
                RegisteredDeviceMeta meta = registryCache != null
                        ? registryCache.findByDeviceKey(entry.getKey()).orElse(null)
                        : null;
                rowsToWrite.add(new SnapshotRow(entry.getKey(), fields, parsed.batchTimestampMs(), meta));
            }
        }

        if (rowsToWrite.isEmpty()) {
            return 0;
        }
        influxDb.writeSnapshots(PublishMode.CYCLE, rowsToWrite, () -> { });
        backfilledRowsTotal.addAndGet(rowsToWrite.size());
        return rowsToWrite.size();
    }

    private static Map<String, Object> toFields(List<TagReading> readings) {
        Map<String, Object> fields = new LinkedHashMap<>();
        Set<String> badTags = new TreeSet<>();
        for (TagReading reading : readings) {
            if (reading.goodQuality()) {
                fields.put(reading.tagName(), reading.value());
            } else {
                badTags.add(reading.tagName());
            }
        }
        if (!badTags.isEmpty()) {
            fields.put(TelemetryProcessingService.BAD_QUALITY_FIELD, String.join(",", badTags));
        }
        return fields;
    }

    private static String requireSafeIdentifier(String table) {
        if (table == null || !SAFE_IDENTIFIER.matcher(table).matches()) {
            throw new IllegalArgumentException("Unsafe InfluxDB table name: " + table);
        }
        return table;
    }

    private static Instant parseInstant(Object raw) {
        if (raw == null) {
            return null;
        }
        String iso = InfluxDbTelemetryService.formatTimestamp(raw);
        if (iso == null || iso.isBlank()) {
            return null;
        }
        try {
            return Instant.parse(iso);
        } catch (Exception e) {
            return null;
        }
    }

    private static String stringValue(Object raw) {
        return raw == null ? null : raw.toString();
    }

    private static boolean isMissingTableError(Throwable error, String tableName) {
        Throwable cursor = error;
        String lowerTable = tableName == null ? "" : tableName.toLowerCase();
        while (cursor != null) {
            String msg = cursor.getMessage();
            if (msg != null) {
                String lower = msg.toLowerCase();
                if (lower.contains("not found") && lower.contains(lowerTable)) {
                    return true;
                }
            }
            cursor = cursor.getCause();
        }
        return false;
    }

    public Map<String, Object> getMetrics() {
        Map<String, Object> metrics = new LinkedHashMap<>();
        metrics.put("enabled", props.gapCheck().enabled());
        metrics.put("autoBackfill", props.gapCheck().autoBackfill());
        metrics.put("lookbackMinutes", props.gapCheck().lookbackMinutes());
        metrics.put("maxAllowedGapSeconds", props.gapCheck().maxAllowedGapSeconds());
        metrics.put("checkRunsTotal", checkRunsTotal.get());
        metrics.put("detectedGapsTotal", detectedGapsTotal.get());
        metrics.put("backfilledRowsTotal", backfilledRowsTotal.get());
        metrics.put("lastRunAt", lastRunAt.get() != null ? lastRunAt.get().toString() : null);
        metrics.put("lastError", lastError.get());
        return metrics;
    }
}
