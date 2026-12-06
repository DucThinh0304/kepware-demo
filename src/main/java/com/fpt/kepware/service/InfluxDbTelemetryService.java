package com.fpt.kepware.service;

import java.math.BigInteger;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;

import com.fpt.kepware.config.InfluxDbProperties;
import com.fpt.kepware.dto.PublishMode;
import com.fpt.kepware.service.KepwarePayloadParser.DeviceKey;
import com.fpt.kepware.service.onboarding.DeviceRegistryCache.RegisteredDeviceMeta;
import com.influxdb.v3.client.InfluxDBClient;
import com.influxdb.v3.client.Point;

import jakarta.annotation.PreDestroy;

import org.jspecify.annotations.Nullable;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

/**
 * Writes complete per-device telemetry snapshots into InfluxDB 3 as a single Point
 * (one table + tags + timestamp + all 10 tag fields) and queries them using SQL over Arrow Flight.
 */
@Service
public class InfluxDbTelemetryService {

    private static final Logger log = LoggerFactory.getLogger(InfluxDbTelemetryService.class);
    private static final Pattern SAFE_RANGE = Pattern.compile("^-(\\d+)([smhdw])$");
    private static final Pattern SAFE_IDENTIFIER = Pattern.compile("^[A-Za-z0-9_.-]+$");
    private static final Pattern SAFE_TAG_VALUE = Pattern.compile("^[A-Za-z0-9_. -]+$");
    private static final BigInteger NANOS_PER_SECOND = BigInteger.valueOf(1_000_000_000L);
    private static final int MAX_RECENT_LIMIT = 500;
    private static final int MAX_EXPORT_LIMIT = 100_000;

    private final InfluxDbProperties props;
    private final InfluxDBClient client;

    private final AtomicLong cycleWrites = new AtomicLong();
    private final AtomicLong onChangeWrites = new AtomicLong();
    private final AtomicLong failedWrites = new AtomicLong();

    public InfluxDbTelemetryService(InfluxDbProperties props) {
        this.props = props;
        if (!props.enabled()) {
            log.info("InfluxDB 3 telemetry writer is disabled (influxdb.enabled=false)");
            this.client = null;
            return;
        }
        if (props.token() == null || props.token().isBlank()
                || props.token().startsWith("replace-with-")) {
            log.warn("InfluxDB 3 token is not configured yet. Set INFLUXDB3_TOKEN or influxdb.token in application.yml.");
        }
        char[] tokenChars = props.token() == null ? new char[0] : props.token().toCharArray();
        this.client = InfluxDBClient.getInstance(props.host(), tokenChars, props.database());
        log.info("InfluxDB 3 client initialized: host={}, database={}, table={}",
                props.host(), props.database(), props.table());
    }

    public void writeSnapshot(DeviceKey deviceKey, PublishMode mode, Map<String, Object> tagValues, long timestampMs) {
        writeSnapshot(deviceKey, mode, tagValues, timestampMs, null);
    }

    public void writeSnapshot(
            DeviceKey deviceKey,
            PublishMode mode,
            Map<String, Object> tagValues,
            long timestampMs,
            @Nullable RegisteredDeviceMeta deviceMeta) {
        if (client == null) {
            return;
        }
        Point point = buildPoint(deviceKey, mode, tagValues, timestampMs, deviceMeta);
        try {
            client.writePoint(point);
            if (mode == PublishMode.CYCLE) {
                cycleWrites.incrementAndGet();
            } else {
                onChangeWrites.incrementAndGet();
            }
            log.info("InfluxDB 3 write OK: device={}, mode={}, fields={}, ts={}",
                    deviceKey.fullName(), mode, tagValues.size(), Instant.ofEpochMilli(timestampMs));
        } catch (Exception e) {
            failedWrites.incrementAndGet();
            log.error("InfluxDB 3 write failed for device={} mode={}: {}",
                    deviceKey.fullName(), mode, e.getMessage());
        }
    }

    Point buildPoint(DeviceKey deviceKey, PublishMode mode, Map<String, Object> tagValues, long timestampMs) {
        return buildPoint(deviceKey, mode, tagValues, timestampMs, null);
    }

    Point buildPoint(
            DeviceKey deviceKey,
            PublishMode mode,
            Map<String, Object> tagValues,
            long timestampMs,
            @Nullable RegisteredDeviceMeta deviceMeta) {
        Point point = Point.measurement(props.table())
                .setTag("channel", deviceKey.channel())
                .setTag("device", deviceKey.device())
                .setTag("publish_mode", mode.name())
                .setTimestamp(Instant.ofEpochMilli(timestampMs));

        if (deviceMeta != null) {
            if (deviceMeta.serialNumber() != null && !deviceMeta.serialNumber().isBlank()) {
                point.setTag("serial_number", deviceMeta.serialNumber());
            }
            if (deviceMeta.deviceType() != null && !deviceMeta.deviceType().isBlank()) {
                point.setTag("device_type", deviceMeta.deviceType());
            }
            if (deviceMeta.deviceName() != null && !deviceMeta.deviceName().isBlank()) {
                point.setTag("device_name", deviceMeta.deviceName());
            }
        }

        for (Map.Entry<String, Object> entry : tagValues.entrySet()) {
            String field = entry.getKey();
            Object val = entry.getValue();
            if (val instanceof Number number) {
                point.setField(field, number.doubleValue());
            } else if (val instanceof Boolean bool) {
                point.setField(field, bool);
            } else if (val != null) {
                point.setField(field, val.toString());
            }
        }
        return point;
    }

    /**
     * Queries recent rows (newest first) from InfluxDB 3 using SQL.
     * Each returned map already has time, channel, device, publish_mode, and all tag columns.
     */
    public List<Map<String, Object>> queryRecent(
            String channel, String device, PublishMode mode, String range, Instant start, Instant stop, int limit) {
        return queryRecent(channel, device, null, null, mode, range, start, stop, limit);
    }

    public List<Map<String, Object>> queryRecent(
            String channel,
            String device,
            String serialNumber,
            String deviceType,
            PublishMode mode,
            String range,
            Instant start,
            Instant stop,
            int limit) {
        int effectiveLimit = Math.max(1, Math.min(limit, MAX_RECENT_LIMIT));
        String sql = buildQuerySql(channel, device, serialNumber, deviceType, mode, range, start, stop, effectiveLimit, true);
        return executeSqlQuery(sql);
    }

    /**
     * Queries rows in chronological order (oldest first) for CSV export.
     */
    public List<Map<String, Object>> queryForExport(
            String channel, String device, PublishMode mode, String range, Instant start, Instant stop, int limit) {
        return queryForExport(channel, device, null, null, mode, range, start, stop, limit);
    }

    public List<Map<String, Object>> queryForExport(
            String channel,
            String device,
            String serialNumber,
            String deviceType,
            PublishMode mode,
            String range,
            Instant start,
            Instant stop,
            int limit) {
        int effectiveLimit = Math.max(1, Math.min(limit, MAX_EXPORT_LIMIT));
        String sql = buildQuerySql(channel, device, serialNumber, deviceType, mode, range, start, stop, effectiveLimit, false);
        return executeSqlQuery(sql);
    }

    String buildQuerySql(
            String channel,
            String device,
            PublishMode mode,
            String range,
            Instant start,
            Instant stop,
            int limit,
            boolean descending) {
        return buildQuerySql(channel, device, null, null, mode, range, start, stop, limit, descending);
    }

    String buildQuerySql(
            String channel,
            String device,
            String serialNumber,
            String deviceType,
            PublishMode mode,
            String range,
            Instant start,
            Instant stop,
            int limit,
            boolean descending) {
        String table = requireSafeIdentifier(props.table(), "table");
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
            String effectiveRange = (range == null || range.isBlank()) ? "-15m" : range.trim();
            predicates.add("time >= now() - INTERVAL '" + toSqlInterval(effectiveRange) + "'");
        }

        if (channel != null && !channel.isBlank()) {
            predicates.add("channel = '" + requireSafeIdentifier(channel.trim(), "channel") + "'");
        }
        if (device != null && !device.isBlank()) {
            predicates.add("device = '" + requireSafeIdentifier(device.trim(), "device") + "'");
        }
        if (serialNumber != null && !serialNumber.isBlank()) {
            predicates.add("serial_number = '" + requireSafeTagValue(serialNumber.trim(), "serialNumber") + "'");
        }
        if (deviceType != null && !deviceType.isBlank()) {
            predicates.add("device_type = '" + requireSafeTagValue(deviceType.trim(), "deviceType") + "'");
        }
        if (mode != null) {
            predicates.add("publish_mode = '" + mode.name() + "'");
        }

        return "SELECT * FROM \"" + table + "\" WHERE "
                + String.join(" AND ", predicates)
                + " ORDER BY time " + (descending ? "DESC" : "ASC")
                + " LIMIT " + limit;
    }

    private List<Map<String, Object>> executeSqlQuery(String sql) {
        if (client == null) {
            throw new IllegalStateException("InfluxDB 3 is disabled");
        }
        try (Stream<Map<String, Object>> stream = client.queryRows(sql)) {
            return stream.map(InfluxDbTelemetryService::normalizeRow).toList();
        } catch (Exception e) {
            if (isMissingTableError(e, props.table())) {
                log.info("InfluxDB 3 table '{}' does not exist yet; returning empty result", props.table());
                return List.of();
            }
            throw e;
        }
    }

    static Map<String, Object> normalizeRow(Map<String, Object> raw) {
        Map<String, Object> ordered = new LinkedHashMap<>();
        if (raw.containsKey("time")) {
            ordered.put("time", formatTimestamp(raw.get("time")));
        }
        if (raw.containsKey("channel")) {
            ordered.put("channel", raw.get("channel"));
        }
        if (raw.containsKey("device")) {
            ordered.put("device", raw.get("device"));
        }
        if (raw.containsKey("publish_mode")) {
            ordered.put("publish_mode", raw.get("publish_mode"));
        }
        if (raw.containsKey("serial_number")) {
            ordered.put("serial_number", raw.get("serial_number"));
        }
        if (raw.containsKey("device_type")) {
            ordered.put("device_type", raw.get("device_type"));
        }
        if (raw.containsKey("device_name")) {
            ordered.put("device_name", raw.get("device_name"));
        }

        Map<String, Object> remaining = new TreeMap<>();
        for (Map.Entry<String, Object> entry : raw.entrySet()) {
            String key = entry.getKey();
            if ("time".equals(key) || "channel".equals(key)
                    || "device".equals(key) || "publish_mode".equals(key)
                    || "serial_number".equals(key) || "device_type".equals(key)
                    || "device_name".equals(key)) {
                continue;
            }
            remaining.put(key, entry.getValue());
        }
        ordered.putAll(remaining);
        return ordered;
    }

    public static String formatTimestamp(Object value) {
        if (value == null) {
            return null;
        }
        if (value instanceof Instant instant) {
            return instant.toString();
        }
        if (value instanceof LocalDateTime ldt) {
            return ldt.toInstant(ZoneOffset.UTC).toString();
        }
        if (value instanceof BigInteger nanos) {
            BigInteger[] parts = nanos.divideAndRemainder(NANOS_PER_SECOND);
            return Instant.ofEpochSecond(parts[0].longValue(), parts[1].longValue()).toString();
        }
        if (value instanceof Long epoch) {
            if (Math.abs(epoch) >= 1_000_000_000_000_000L) {
                return Instant.ofEpochSecond(epoch / 1_000_000_000L, epoch % 1_000_000_000L).toString();
            }
            return Instant.ofEpochMilli(epoch).toString();
        }
        return value.toString();
    }

    public static String toSqlInterval(String range) {
        Matcher matcher = SAFE_RANGE.matcher(range);
        if (!matcher.matches()) {
            throw new IllegalArgumentException("Invalid range format (examples: -30s, -15m, -1h, -24h, -7d)");
        }
        String amount = matcher.group(1);
        String unit = switch (matcher.group(2)) {
            case "s" -> "seconds";
            case "m" -> "minutes";
            case "h" -> "hours";
            case "d" -> "days";
            case "w" -> "weeks";
            default -> throw new IllegalArgumentException("Unsupported range unit: " + matcher.group(2));
        };
        return amount + " " + unit;
    }

    private static String requireSafeIdentifier(String value, String fieldName) {
        if (value == null || !SAFE_IDENTIFIER.matcher(value).matches()) {
            throw new IllegalArgumentException("Invalid " + fieldName + " filter");
        }
        return value;
    }

    private static String requireSafeTagValue(String value, String fieldName) {
        if (value == null || !SAFE_TAG_VALUE.matcher(value).matches()) {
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

    public boolean isEnabled() {
        return props.enabled();
    }

    /** Shares the initialized InfluxDB 3 client with companion writers (e.g. alert time-series storage). */
    public InfluxDBClient getClient() {
        return client;
    }

    public String getHost() {
        return props.host();
    }

    public String getDatabase() {
        return props.database();
    }

    public String getTable() {
        return props.table();
    }

    public long getCycleWrites() {
        return cycleWrites.get();
    }

    public long getOnChangeWrites() {
        return onChangeWrites.get();
    }

    public long getFailedWrites() {
        return failedWrites.get();
    }

    @PreDestroy
    public void close() {
        if (client != null) {
            try {
                client.close();
            } catch (Exception e) {
                log.warn("Error closing InfluxDB 3 client: {}", e.getMessage());
            }
        }
    }
}
