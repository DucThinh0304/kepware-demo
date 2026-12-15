package com.fpt.kepware.service;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.regex.Pattern;

import com.fpt.kepware.config.DurabilityProperties;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

/**
 * Scheduled InfluxDB 3 gap-detection job for {@code CYCLE} devices that inspects missing intervals
 * using {@code LAG(time)} and reports unrecoverable gaps via {@code GAP_UNRECOVERABLE}.
 */
@Service
public class GapDetectionBackfillService {

    private static final Logger log = LoggerFactory.getLogger(GapDetectionBackfillService.class);
    private static final Pattern SAFE_IDENTIFIER = Pattern.compile("^[A-Za-z0-9_.-]+$");

    private final DurabilityProperties props;
    private final InfluxDbTelemetryService influxDb;

    private final AtomicLong detectedGapsTotal = new AtomicLong();
    private final AtomicLong checkRunsTotal = new AtomicLong();
    private final AtomicReference<Instant> lastRunAt = new AtomicReference<>();
    private final AtomicReference<String> lastError = new AtomicReference<>();

    public GapDetectionBackfillService(
            DurabilityProperties props,
            InfluxDbTelemetryService influxDb) {
        this.props = props;
        this.influxDb = influxDb;
    }

    @Scheduled(fixedDelayString = "${durability.gap-check.interval-ms:60000}")
    public void scheduledGapCheck() {
        if (!props.gapCheck().enabled()) {
            return;
        }
        runGapCheck(props.gapCheck().lookbackMinutes());
    }

    public Map<String, Object> runGapCheck(int lookbackMinutes) {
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
                summary.put("gaps", List.of());
                return summary;
            }
            lastError.set(e.getMessage());
            log.warn("Gap detection query failed: {}", e.getMessage());
            summary.put("influxActive", true);
            summary.put("error", e.getMessage());
            summary.put("detectedGaps", 0);
            summary.put("gaps", List.of());
            return summary;
        }

        detectedGapsTotal.addAndGet(gapRows.size());
        List<Map<String, Object>> gapDetails = new ArrayList<>();

        for (Map<String, Object> gapRow : gapRows) {
            String channel = stringValue(gapRow.get("channel"));
            String device = stringValue(gapRow.get("device"));
            Instant prevTime = parseInstant(gapRow.get("prev_time"));
            Instant gapTime = parseInstant(gapRow.get("time"));
            long gapSeconds = (prevTime != null && gapTime != null)
                    ? Duration.between(prevTime, gapTime).getSeconds()
                    : 0L;

            log.warn("GAP_UNRECOVERABLE {} seconds={} reason=CYCLE_GAP_DETECTED device={} prev={} time={}",
                    channel, gapSeconds, device, prevTime, gapTime);

            Map<String, Object> detail = new LinkedHashMap<>();
            detail.put("channel", channel);
            detail.put("device", device);
            detail.put("prevTime", prevTime != null ? prevTime.toString() : null);
            detail.put("time", gapTime != null ? gapTime.toString() : null);
            detail.put("gapSeconds", gapSeconds);
            gapDetails.add(detail);
        }

        summary.put("influxActive", true);
        summary.put("detectedGaps", gapRows.size());
        summary.put("gaps", gapDetails);
        return summary;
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
        metrics.put("lookbackMinutes", props.gapCheck().lookbackMinutes());
        metrics.put("maxAllowedGapSeconds", props.gapCheck().maxAllowedGapSeconds());
        metrics.put("checkRunsTotal", checkRunsTotal.get());
        metrics.put("detectedGapsTotal", detectedGapsTotal.get());
        metrics.put("lastRunAt", lastRunAt.get() != null ? lastRunAt.get().toString() : null);
        metrics.put("lastError", lastError.get());
        return metrics;
    }
}
