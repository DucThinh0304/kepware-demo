package com.fpt.kepware.service;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;

import com.fpt.kepware.config.InfluxDbProperties;
import com.fpt.kepware.dto.PublishMode;
import com.fpt.kepware.service.KepwarePayloadParser.DeviceKey;
import com.fpt.kepware.service.onboarding.DeviceRegistryCache.RegisteredDeviceMeta;
import com.influxdb.v3.client.InfluxDBApiHttpException;
import com.influxdb.v3.client.InfluxDBClient;
import com.influxdb.v3.client.Point;

import jakarta.annotation.PreDestroy;

import org.jspecify.annotations.Nullable;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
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

    /** 4xx codes that mean "fix config / slow down", not "bad data": retry them instead of dead-lettering. */
    private static final Set<Integer> RETRYABLE_4XX = Set.of(401, 403, 404, 408, 429);

    private final InfluxDbProperties props;
    private final @Nullable InfluxDBClient client;
    private final @Nullable BatchWriter<PendingMessage> batchWriter;
    private final Path deadLetterFile;

    private final AtomicLong cycleWrites = new AtomicLong();
    private final AtomicLong onChangeWrites = new AtomicLong();
    private final AtomicLong failedWrites = new AtomicLong();
    private final AtomicLong deadLetteredWrites = new AtomicLong();

    @Autowired
    public InfluxDbTelemetryService(InfluxDbProperties props) {
        this(props, props.enabled() ? createClient(props) : null);
    }

    InfluxDbTelemetryService(InfluxDbProperties props, @Nullable InfluxDBClient client) {
        this.props = props;
        this.client = client;
        this.deadLetterFile = Path.of(props.deadLetterFile() != null && !props.deadLetterFile().isBlank()
                ? props.deadLetterFile()
                : InfluxDbProperties.DEFAULT_DEAD_LETTER_FILE);
        if (client == null) {
            log.info("InfluxDB 3 telemetry writer is disabled (influxdb.enabled=false)");
            this.batchWriter = null;
            return;
        }
        InfluxDbProperties.Batch batch = props.batch();
        if (batch != null && batch.enabled()) {
            this.batchWriter = new BatchWriter<>("influx-batch-writer", batch.maxSize(), batch.maxMessages(),
                    batch.flushIntervalMs(), batch.queueCapacity(), m -> m.rows().size(), this::writeBatch);
            log.info("InfluxDB 3 batching on: max-size={}, max-messages={}, flush-interval-ms={}, queue-capacity={}",
                    batch.maxSize(), batch.maxMessages(), batch.flushIntervalMs(), batch.queueCapacity());
        } else {
            // One MQTT message per request, still off the MQTT thread and still retried / acked after write.
            this.batchWriter = new BatchWriter<>("influx-writer", Integer.MAX_VALUE, 1, 1, 1000,
                    m -> m.rows().size(), this::writeBatch);
        }
        log.info("InfluxDB 3 dead-letter file for rejected rows: {}", deadLetterFile.toAbsolutePath());
    }

    private static InfluxDBClient createClient(InfluxDbProperties props) {
        if (props.token() == null || props.token().isBlank()
                || props.token().startsWith("replace-with-")) {
            log.warn("InfluxDB 3 token is not configured yet. Set INFLUXDB3_TOKEN or influxdb.token in application.yml.");
        }
        char[] tokenChars = props.token() == null ? new char[0] : props.token().toCharArray();
        InfluxDBClient created = InfluxDBClient.getInstance(props.host(), tokenChars, props.database());
        log.info("InfluxDB 3 client initialized: host={}, database={}, table={}",
                props.host(), props.database(), props.table());
        return created;
    }

    /** One device row of a write. */
    public record SnapshotRow(
            DeviceKey deviceKey, Map<String, Object> fields, long timestampMs, @Nullable RegisteredDeviceMeta meta) {
    }

    /** One device row for synchronous transactional ingest into an explicit InfluxDB table. */
    public record IngestRow(
            DeviceKey deviceKey,
            PublishMode mode,
            Map<String, Object> fields,
            long timestampMs,
            @Nullable RegisteredDeviceMeta meta) {
    }

    private record PendingRow(Point point, PublishMode mode) {
    }

    /** All rows of one MQTT message plus its acknowledgement, which runs only once the rows are stored. */
    private record PendingMessage(List<PendingRow> rows, Runnable ack) {
    }

    /**
     * Queues all rows of one MQTT message for writing. {@code ack} runs after InfluxDB has stored the
     * rows (or they were saved to the dead-letter file); it runs even when {@code rows} is empty, in
     * order with the other messages. If the writer is shutting down, {@code ack} never runs and the
     * broker redelivers the message. Counters count rows, not requests.
     */
    public void writeSnapshots(PublishMode mode, List<SnapshotRow> rows, Runnable ack) {
        if (client == null || batchWriter == null) {
            ack.run(); // storage disabled: nothing to protect
            return;
        }
        List<PendingRow> pending = rows.stream()
                .map(r -> new PendingRow(buildPoint(r.deviceKey(), mode, r.fields(), r.timestampMs(), r.meta()), mode))
                .toList();
        if (!batchWriter.add(new PendingMessage(pending, ack))) {
            log.warn("InfluxDB writer is shutting down; {} row(s) not queued, MQTT message left unacknowledged "
                    + "for redelivery", pending.size());
        }
    }

    /**
     * Synchronous transactional write used by {@link TelemetryIngestor}. Writes directly to {@code targetTable}
     * without queueing: retryable errors propagate so the caller rolls back and retries, while non-retryable
     * 4xx data errors are saved to the dead-letter file.
     */
    public void writeSnapshotsSync(String targetTable, List<IngestRow> rows) {
        String safeTable = requireSafeIdentifier(targetTable, "table");
        if (client == null || rows == null || rows.isEmpty()) {
            return;
        }
        List<Point> points = rows.stream()
                .map(r -> buildPoint(safeTable, r.deviceKey(), r.mode(), r.fields(), r.timestampMs(), r.meta()))
                .toList();
        try {
            client.writePoints(points);
            long cycle = rows.stream().filter(r -> r.mode() == PublishMode.CYCLE).count();
            cycleWrites.addAndGet(cycle);
            onChangeWrites.addAndGet(rows.size() - cycle);
            log.debug("InfluxDB 3 sync write OK: table={}, rows={}", safeTable, rows.size());
        } catch (RuntimeException e) {
            failedWrites.addAndGet(rows.size());
            if (!isRejectedData(e)) {
                throw e;
            }
            deadLetterPoints(points, e);
        }
    }

    /**
     * Batch sink. Throwing means "not stored": {@link BatchWriter} retries the same batch with backoff and
     * no message is acknowledged. Rows InfluxDB rejects as invalid go to the dead-letter file instead,
     * because retrying them can never succeed.
     */
    private void writeBatch(List<PendingMessage> messages) {
        List<PendingRow> rows = messages.stream().flatMap(m -> m.rows().stream()).toList();
        if (!rows.isEmpty()) {
            try {
                client.writePoints(rows.stream().map(PendingRow::point).toList());
                long cycle = rows.stream().filter(r -> r.mode() == PublishMode.CYCLE).count();
                cycleWrites.addAndGet(cycle);
                onChangeWrites.addAndGet(rows.size() - cycle);
                log.debug("InfluxDB 3 write OK: messages={}, rows={}", messages.size(), rows.size());
            } catch (RuntimeException e) {
                failedWrites.addAndGet(rows.size());
                if (!isRejectedData(e)) {
                    throw e;
                }
                // Partial write: InfluxDB kept the valid rows; re-writing them on replay is an idempotent overwrite.
                deadLetterPoints(rows.stream().map(PendingRow::point).toList(), e);
            }
        }
        for (PendingMessage message : messages) {
            try {
                message.ack().run();
            } catch (Exception e) {
                log.warn("MQTT ack failed (message will be redelivered, write is idempotent): {}", e.getMessage());
            }
        }
    }

    public static boolean isRejectedData(Throwable e) {
        for (Throwable t = e; t != null; t = t.getCause()) {
            if (t instanceof InfluxDBApiHttpException http) {
                int code = http.statusCode();
                return code >= 400 && code < 500 && !RETRYABLE_4XX.contains(code);
            }
        }
        return false;
    }

    private synchronized void deadLetterPoints(List<Point> points, Exception cause) {
        List<String> lines = points.stream().map(Point::toLineProtocol).toList();
        try {
            Path parent = deadLetterFile.toAbsolutePath().getParent();
            if (parent != null) {
                Files.createDirectories(parent);
            }
            Files.write(deadLetterFile, lines, StandardCharsets.UTF_8,
                    StandardOpenOption.CREATE, StandardOpenOption.APPEND);
        } catch (IOException io) {
            // Not stored anywhere yet: throw so the batch is retried and nothing is acknowledged.
            throw new UncheckedIOException("Cannot write dead-letter file " + deadLetterFile, io);
        }
        deadLetteredWrites.addAndGet(points.size());
        log.error("InfluxDB 3 rejected {} row(s) as invalid; saved to dead-letter file {} for review/replay: {}",
                points.size(), deadLetterFile.toAbsolutePath(), cause.getMessage());
    }

    Point buildPoint(DeviceKey deviceKey, PublishMode mode, Map<String, Object> tagValues, long timestampMs) {
        return buildPoint(props.table(), deviceKey, mode, tagValues, timestampMs, null);
    }

    Point buildPoint(
            DeviceKey deviceKey,
            PublishMode mode,
            Map<String, Object> tagValues,
            long timestampMs,
            @Nullable RegisteredDeviceMeta deviceMeta) {
        return buildPoint(props.table(), deviceKey, mode, tagValues, timestampMs, deviceMeta);
    }

    Point buildPoint(
            String table,
            DeviceKey deviceKey,
            PublishMode mode,
            Map<String, Object> tagValues,
            long timestampMs,
            @Nullable RegisteredDeviceMeta deviceMeta) {
        Point point = Point.measurement(table)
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

    public List<Map<String, Object>> queryRecentForTable(
            String targetTable, String channel, String device, String range, int limit) {
        int effectiveLimit = Math.max(1, Math.min(limit, MAX_RECENT_LIMIT));
        String safeTable = requireSafeIdentifier(targetTable, "table");
        String sql = buildQuerySql(safeTable, channel, device, null, null, null, range, null, null, effectiveLimit, true);
        return executeSqlQuery(sql, safeTable);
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
        return buildQuerySql(table, channel, device, serialNumber, deviceType, mode, range, start, stop, limit, descending);
    }

    String buildQuerySql(
            String table,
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

    /** Runs a hand-written SQL query (already checked by SqlQueryService); keeps the SELECT's column order. */
    public List<Map<String, Object>> queryRawSql(String sql, int maxRows) {
        if (client == null) {
            throw new IllegalStateException("InfluxDB 3 is disabled");
        }
        try (Stream<Map<String, Object>> stream = client.queryRows(sql)) {
            return stream.limit(maxRows).map(raw -> {
                Map<String, Object> row = new LinkedHashMap<>(raw);
                row.computeIfPresent("time", (k, v) -> formatTimestamp(v));
                return row;
            }).toList();
        }
    }

    private List<Map<String, Object>> executeSqlQuery(String sql) {
        return executeSqlQuery(sql, props.table());
    }

    private List<Map<String, Object>> executeSqlQuery(String sql, String tableName) {
        if (client == null) {
            throw new IllegalStateException("InfluxDB 3 is disabled");
        }
        try (Stream<Map<String, Object>> stream = client.queryRows(sql)) {
            return stream.map(InfluxDbTelemetryService::normalizeRow).toList();
        } catch (Exception e) {
            if (isMissingTableError(e, tableName)) {
                log.info("InfluxDB 3 table '{}' does not exist yet; returning empty result", tableName);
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
        if (raw.get("serial_number") != null) {
            ordered.put("serial_number", raw.get("serial_number"));
        }
        if (raw.get("device_type") != null) {
            ordered.put("device_type", raw.get("device_type"));
        }
        if (raw.get("device_name") != null) {
            ordered.put("device_name", raw.get("device_name"));
        }

        Map<String, Object> remaining = new TreeMap<>();
        for (Map.Entry<String, Object> entry : raw.entrySet()) {
            String key = entry.getKey();
            if ("time".equals(key) || "channel".equals(key)
                    || "device".equals(key) || "publish_mode".equals(key)
                    || "serial_number".equals(key) || "device_type".equals(key)
                    || "device_name".equals(key)
                    || entry.getValue() == null) {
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

    /** Rows InfluxDB rejected as invalid and that were saved to the dead-letter file. */
    public long getDeadLetteredWrites() {
        return deadLetteredWrites.get();
    }

    /** MQTT messages waiting to be written (and acknowledged). Growing steadily = InfluxDB can't keep up. */
    public int getQueuedMessages() {
        return batchWriter != null ? batchWriter.queuedCount() : 0;
    }

    @PreDestroy
    public void close() {
        if (batchWriter != null) {
            batchWriter.close(); // last attempt for queued rows before the client goes away
        }
        if (client != null) {
            try {
                client.close();
            } catch (Exception e) {
                log.warn("Error closing InfluxDB 3 client: {}", e.getMessage());
            }
        }
    }
}
