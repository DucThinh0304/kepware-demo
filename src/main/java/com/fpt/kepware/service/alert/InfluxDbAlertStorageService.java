package com.fpt.kepware.service.alert;

import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.regex.Pattern;
import java.util.stream.Stream;

import com.fpt.kepware.config.AlertProperties;
import com.fpt.kepware.dto.alert.AlertSeverity;
import com.fpt.kepware.dto.alert.AlertStatus;
import com.fpt.kepware.service.InfluxDbTelemetryService;
import com.influxdb.v3.client.InfluxDBClient;
import com.influxdb.v3.client.Point;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

/**
 * Stores and queries time-series alert events in InfluxDB 3 Core (default table: asset_alerts),
 * sharing the existing InfluxDB 3 connection from {@link InfluxDbTelemetryService}.
 */
@Service
public class InfluxDbAlertStorageService {

    private static final Logger log = LoggerFactory.getLogger(InfluxDbAlertStorageService.class);
    private static final Pattern SAFE_IDENTIFIER = Pattern.compile("^[A-Za-z0-9_.-]+$");
    private static final int MAX_QUERY_LIMIT = 1_000;
    private static final int MAX_EXPORT_LIMIT = 100_000;

    private final InfluxDbTelemetryService telemetryService;
    private final AlertProperties alertProperties;

    private final AtomicLong alertWrites = new AtomicLong();
    private final AtomicLong failedWrites = new AtomicLong();

    public record AlertPointPayload(
            Long ruleId,
            String ruleName,
            String channelName,
            String assetName,
            String publishMode,
            AlertSeverity severity,
            AlertStatus status,
            String message,
            String mvelExpression,
            String signalSnapshotJson,
            Instant eventTimestamp
    ) {
    }

    public InfluxDbAlertStorageService(
            InfluxDbTelemetryService telemetryService,
            AlertProperties alertProperties) {
        this.telemetryService = telemetryService;
        this.alertProperties = alertProperties;
    }

    public boolean isActive() {
        return alertProperties.storage().influxdbAlertsEnabled()
                && telemetryService.isEnabled()
                && telemetryService.getClient() != null;
    }

    public void writeAlert(AlertPointPayload payload) {
        if (!isActive()) {
            return;
        }
        Point point = buildAlertPoint(payload);
        try {
            telemetryService.getClient().writePoint(point);
            alertWrites.incrementAndGet();
            log.atInfo()
                    .addKeyValue("event", "influxdb_alert_written")
                    .addKeyValue("table", getTable())
                    .addKeyValue("ruleId", payload.ruleId())
                    .addKeyValue("asset", payload.channelName() + "." + payload.assetName())
                    .addKeyValue("status", payload.status())
                    .log("Alert event persisted to InfluxDB 3");
        } catch (Exception e) {
            failedWrites.incrementAndGet();
            log.atError()
                    .addKeyValue("event", "influxdb_alert_write_failed")
                    .addKeyValue("ruleId", payload.ruleId())
                    .addKeyValue("asset", payload.channelName() + "." + payload.assetName())
                    .addKeyValue("error", e.getMessage())
                    .log("Failed to write alert event to InfluxDB 3");
        }
    }

    public Point buildAlertPoint(AlertPointPayload payload) {
        String table = requireSafeIdentifier(getTable(), "influxdbTable");
        Point point = Point.measurement(table)
                .setTag("channel", payload.channelName())
                .setTag("device", payload.assetName())
                .setTag("rule_id", String.valueOf(payload.ruleId()))
                .setTag("rule_name", payload.ruleName())
                .setTag("severity", payload.severity().name())
                .setTag("status", payload.status().name())
                .setTag("publish_mode", payload.publishMode() == null ? "UNKNOWN" : payload.publishMode())
                .setField("message", payload.message() == null ? "" : payload.message())
                .setField("mvel_expression", payload.mvelExpression() == null ? "" : payload.mvelExpression())
                .setField("snapshot_json", payload.signalSnapshotJson() == null ? "{}" : payload.signalSnapshotJson())
                .setTimestamp(payload.eventTimestamp() == null ? Instant.now() : payload.eventTimestamp());
        return point;
    }

    public List<Map<String, Object>> queryAlerts(
            String channel,
            String device,
            Long ruleId,
            AlertSeverity severity,
            AlertStatus status,
            String range,
            Instant start,
            Instant stop,
            int limit) {
        int effectiveLimit = Math.max(1, Math.min(limit, MAX_QUERY_LIMIT));
        String sql = buildQuerySql(channel, device, ruleId, severity, status, range, start, stop, effectiveLimit, true);
        return executeSqlQuery(sql);
    }

    public List<Map<String, Object>> queryAlertsForExport(
            String channel,
            String device,
            Long ruleId,
            AlertSeverity severity,
            AlertStatus status,
            String range,
            Instant start,
            Instant stop,
            int limit) {
        int effectiveLimit = Math.max(1, Math.min(limit, MAX_EXPORT_LIMIT));
        String sql = buildQuerySql(channel, device, ruleId, severity, status, range, start, stop, effectiveLimit, false);
        return executeSqlQuery(sql);
    }

    String buildQuerySql(
            String channel,
            String device,
            Long ruleId,
            AlertSeverity severity,
            AlertStatus status,
            String range,
            Instant start,
            Instant stop,
            int limit,
            boolean descending) {
        String table = requireSafeIdentifier(getTable(), "table");
        List<String> predicates = new ArrayList<>();

        if (start != null) {
            predicates.add("time >= '" + start + "'");
            if (stop != null) {
                if (stop.isBefore(start)) {
                    throw new IllegalArgumentException("'stop' timestamp must be greater than or equal to 'start'");
                }
                predicates.add("time <= '" + stop + "'");
            }
        } else {
            String effectiveRange = (range == null || range.isBlank()) ? "-24h" : range.trim();
            predicates.add("time >= now() - INTERVAL '" + InfluxDbTelemetryService.toSqlInterval(effectiveRange) + "'");
        }

        if (channel != null && !channel.isBlank()) {
            predicates.add("channel = '" + requireSafeIdentifier(channel.trim(), "channel") + "'");
        }
        if (device != null && !device.isBlank()) {
            predicates.add("device = '" + requireSafeIdentifier(device.trim(), "device") + "'");
        }
        if (ruleId != null) {
            predicates.add("rule_id = '" + ruleId + "'");
        }
        if (severity != null) {
            predicates.add("severity = '" + severity.name() + "'");
        }
        if (status != null) {
            predicates.add("status = '" + status.name() + "'");
        }

        return "SELECT * FROM \"" + table + "\" WHERE "
                + String.join(" AND ", predicates)
                + " ORDER BY time " + (descending ? "DESC" : "ASC")
                + " LIMIT " + limit;
    }

    private List<Map<String, Object>> executeSqlQuery(String sql) {
        InfluxDBClient client = telemetryService.getClient();
        if (!alertProperties.storage().influxdbAlertsEnabled() || client == null) {
            throw new IllegalStateException("InfluxDB 3 alert storage is disabled");
        }
        try (Stream<Map<String, Object>> stream = client.queryRows(sql)) {
            return stream.map(InfluxDbAlertStorageService::normalizeRow).toList();
        } catch (Exception e) {
            if (isMissingTableError(e, getTable())) {
                log.info("InfluxDB 3 alert table '{}' does not exist yet; returning empty result", getTable());
                return List.of();
            }
            throw e;
        }
    }

    private static Map<String, Object> normalizeRow(Map<String, Object> raw) {
        Map<String, Object> ordered = new LinkedHashMap<>();
        List<String> priority = List.of(
                "time", "channel", "device", "publish_mode", "rule_id", "rule_name", "severity", "status", "message");
        for (String key : priority) {
            if (raw.containsKey(key)) {
                ordered.put(key, "time".equals(key)
                        ? InfluxDbTelemetryService.formatTimestamp(raw.get(key))
                        : raw.get(key));
            }
        }
        Map<String, Object> remaining = new TreeMap<>();
        for (Map.Entry<String, Object> entry : raw.entrySet()) {
            if (!ordered.containsKey(entry.getKey())) {
                remaining.put(entry.getKey(), entry.getValue());
            }
        }
        ordered.putAll(remaining);
        return ordered;
    }

    private static String requireSafeIdentifier(String value, String fieldName) {
        if (value == null || !SAFE_IDENTIFIER.matcher(value).matches()) {
            throw new IllegalArgumentException("Invalid " + fieldName + " filter");
        }
        return value;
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

    public String getTable() {
        return alertProperties.storage().influxdbTable();
    }

    public long getAlertWrites() {
        return alertWrites.get();
    }

    public long getFailedWrites() {
        return failedWrites.get();
    }
}
