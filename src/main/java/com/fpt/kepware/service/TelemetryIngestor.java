package com.fpt.kepware.service;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.atomic.AtomicLong;

import javax.sql.DataSource;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fpt.kepware.config.AlertProperties;
import com.fpt.kepware.config.DataLoggerProperties;
import com.fpt.kepware.config.DemoProperties;
import com.fpt.kepware.dto.PublishMode;
import com.fpt.kepware.entity.OnboardedDeviceEntity;
import com.fpt.kepware.repository.OnboardedDeviceRepository;
import com.fpt.kepware.service.DeviceSnapshotCache.MergeResult;
import com.fpt.kepware.service.DeviceSnapshotCache.Stage;
import com.fpt.kepware.service.InfluxDbTelemetryService.IngestRow;
import com.fpt.kepware.service.KepwarePayloadParser.DeviceKey;
import com.fpt.kepware.service.KepwarePayloadParser.TagReading;
import com.fpt.kepware.service.PipelineHealthMonitor.SeqSummary;
import com.fpt.kepware.service.alert.AlertEvaluationService;
import com.fpt.kepware.service.onboarding.DeviceRegistryCache;
import com.fpt.kepware.service.onboarding.DeviceRegistryCache.RegisteredDeviceMeta;

import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Polls PostgreSQL {@code telemetry_landing} and ingests DataLogger narrow rows into InfluxDB 3
 * and {@link AlertEvaluationService} inside a single PostgreSQL transaction per batch.
 */
@Service
public class TelemetryIngestor {

    private static final Logger log = LoggerFactory.getLogger(TelemetryIngestor.class);
    private static final Set<String> METADATA_COLUMNS = Set.of(
            "time", "channel", "device", "publish_mode",
            "serial_number", "device_type", "device_name", TelemetryProcessingService.BAD_QUALITY_FIELD);

    public static class SimulatedCrashException extends RuntimeException {
        public SimulatedCrashException(String message) {
            super(message);
        }
    }

    public record IngestResult(
            int claimedRows,
            int validRows,
            int unknownRows,
            int deduplicatedRows,
            int snapshotsWritten,
            int staleReplays,
            boolean skippedDueToBackoff
    ) {
        public static IngestResult empty() {
            return new IngestResult(0, 0, 0, 0, 0, 0, false);
        }

        public static IngestResult skippedBackoff() {
            return new IngestResult(0, 0, 0, 0, 0, 0, true);
        }
    }

    private record LandingRow(
            long id,
            String itemId,
            @Nullable Double numValue,
            @Nullable String strValue,
            @Nullable Integer quality,
            LocalDateTime itemTs,
            @Nullable Timestamp insertedAt
    ) {
    }

    private record ParsedReading(
            long id,
            DeviceKey deviceKey,
            String tagName,
            @Nullable Object value,
            boolean goodQuality,
            long timestampMs
    ) {
    }

    private record DeviceTsKey(DeviceKey deviceKey, long timestampMs) {
    }

    private record DedupKey(DeviceKey deviceKey, long timestampMs, String tagName) {
    }

    private record PendingEval(
            DeviceKey deviceKey,
            PublishMode mode,
            MergeResult transition,
            long timestampMs
    ) {
    }

    private record UnknownItemRow(
            long id,
            String itemId,
            @Nullable Double numValue,
            @Nullable String strValue,
            @Nullable Integer quality,
            String itemTs,
            String reason
    ) {
    }

    private record BatchCommitPayload(
            Stage stage,
            IngestResult result,
            Map<String, Long> latestSeqByDevice,
            Map<String, SeqSummary> seqWindowsByDevice
    ) {
    }

    private final DataLoggerProperties props;
    private final DemoProperties demoProps;
    private final JdbcTemplate jdbcTemplate;
    private final TransactionTemplate transactionTemplate;
    private final DeviceRegistryCache registryCache;
    private final DeviceSnapshotCache ingestorSnapshotCache;
    private final InfluxDbTelemetryService influxDb;
    private final AlertEvaluationService alertEvaluationService;
    private final AlertProperties alertProperties;
    private final ObjectMapper objectMapper;
    private final @Nullable PipelineHealthMonitor healthMonitor;
    private final @Nullable OnboardedDeviceRepository deviceRepository;
    private final ZoneId itemTsZone;
    private final Path unknownItemDeadLetterFile;
    private final boolean skipLockedSupported;

    private final Object unknownDlqLock = new Object();

    private volatile Clock clock = Clock.systemUTC();
    private volatile String crashPointOverride;
    private volatile int retryAttempt = 0;
    private volatile Instant nextRetryAfter = Instant.EPOCH;

    private final AtomicLong totalRowsIngested = new AtomicLong();
    private final AtomicLong totalUnknownDeadLettered = new AtomicLong();
    private final AtomicLong totalDeduplicated = new AtomicLong();

    @Autowired
    public TelemetryIngestor(
            DataLoggerProperties props,
            DemoProperties demoProps,
            JdbcTemplate jdbcTemplate,
            TransactionTemplate transactionTemplate,
            DeviceRegistryCache registryCache,
            @Qualifier("ingestorSnapshotCache") DeviceSnapshotCache ingestorSnapshotCache,
            InfluxDbTelemetryService influxDb,
            AlertEvaluationService alertEvaluationService,
            AlertProperties alertProperties,
            ObjectMapper objectMapper,
            @Nullable PipelineHealthMonitor healthMonitor,
            @Nullable OnboardedDeviceRepository deviceRepository) {
        this.props = props;
        this.demoProps = demoProps;
        this.jdbcTemplate = jdbcTemplate;
        this.transactionTemplate = transactionTemplate;
        this.registryCache = registryCache;
        this.ingestorSnapshotCache = ingestorSnapshotCache;
        this.influxDb = influxDb;
        this.alertEvaluationService = alertEvaluationService;
        this.alertProperties = alertProperties;
        this.objectMapper = objectMapper;
        this.healthMonitor = healthMonitor;
        this.deviceRepository = deviceRepository;
        this.itemTsZone = ZoneId.of(props.itemTsZone());
        this.unknownItemDeadLetterFile = Path.of(props.unknownItemDeadLetterFile());
        this.skipLockedSupported = detectSkipLockedSupport(jdbcTemplate);
    }

    public void setClock(Clock clock) {
        this.clock = clock != null ? clock : Clock.systemUTC();
    }

    public void setCrashPointOverride(@Nullable String crashPointOverride) {
        this.crashPointOverride = crashPointOverride;
    }

    @EventListener(ApplicationReadyEvent.class)
    public void hydrateOnStartup() {
        if (!props.enabled() || !influxDb.isEnabled() || influxDb.getClient() == null || deviceRepository == null) {
            return;
        }
        List<OnboardedDeviceEntity> devices;
        try {
            devices = deviceRepository.findAll();
        } catch (Exception e) {
            log.warn("Could not list onboarded devices for ingestor snapshot hydration: {}", e.getMessage());
            return;
        }
        int hydrated = 0;
        for (OnboardedDeviceEntity device : devices) {
            if (hydrateDevice(device.getKepwareChannel(), device.getKepwareDevice())) {
                hydrated++;
            }
        }
        if (hydrated > 0) {
            log.info("Hydrated ingestorSnapshotCache for {} onboarded device(s) from InfluxDB 3 table '{}'",
                    hydrated, props.influxTable());
        }
    }

    private boolean hydrateDevice(String channel, String device) {
        if (channel == null || channel.isBlank() || device == null || device.isBlank()) {
            return false;
        }
        try {
            List<Map<String, Object>> rows = influxDb.queryRecentForTable(
                    props.influxTable(), channel, device, "-24h", 1);
            if (rows.isEmpty()) {
                return false;
            }
            Map<String, Object> latest = rows.getFirst();
            Instant rowTime = parseRowTime(latest.get("time"));
            Map<String, Object> tagValues = new LinkedHashMap<>();
            for (Map.Entry<String, Object> entry : latest.entrySet()) {
                if (!METADATA_COLUMNS.contains(entry.getKey()) && entry.getValue() != null) {
                    tagValues.put(entry.getKey(), entry.getValue());
                }
            }
            if (tagValues.isEmpty()) {
                return false;
            }
            ingestorSnapshotCache.hydrate(new DeviceKey(channel, device), tagValues, rowTime);
            return true;
        } catch (Exception e) {
            log.warn("Could not hydrate ingestor snapshot for {}.{}: {}", channel, device, e.getMessage());
            return false;
        }
    }

    @Scheduled(fixedDelayString = "${datalogger.poll-interval-ms:1000}")
    public void pollAndIngest() {
        if (!props.enabled()) {
            return;
        }
        if (clock.instant().isBefore(nextRetryAfter)) {
            return;
        }
        try {
            ingestOnce();
        } catch (RuntimeException ignored) {
            // Backoff, alert rehydration, and INGEST_RETRY log were already handled in ingestOnce().
        }
    }

    /**
     * Claims all currently pending rows from {@code telemetry_landing}, writes snapshots to InfluxDB,
     * evaluates alerts, and marks rows ingested in a single PostgreSQL transaction.
     */
    public IngestResult ingestOnce() {
        try {
            BatchCommitPayload payload = transactionTemplate.execute(status -> executeBatchInTransaction());
            if (payload == null) {
                retryAttempt = 0;
                nextRetryAfter = Instant.EPOCH;
                return IngestResult.empty();
            }

            // Stage commits only after PostgreSQL commit succeeds.
            payload.stage().commit();
            retryAttempt = 0;
            nextRetryAfter = Instant.EPOCH;

            IngestResult r = payload.result();
            totalRowsIngested.addAndGet(r.claimedRows());
            totalUnknownDeadLettered.addAndGet(r.unknownRows());
            totalDeduplicated.addAndGet(r.deduplicatedRows());

            log.info("INGEST_BATCH rows={} snapshots={} unknown={} dedup={} table={}",
                    r.claimedRows(), r.snapshotsWritten(), r.unknownRows(), r.deduplicatedRows(),
                    props.influxTable());

            if (healthMonitor != null) {
                long pendingAfter = queryPendingCountSafely();
                healthMonitor.onIngestSuccess(
                        r.claimedRows(), pendingAfter, payload.latestSeqByDevice(), payload.seqWindowsByDevice());
            }
            return r;
        } catch (RuntimeException ex) {
            try {
                alertEvaluationService.rehydrateActiveStates();
            } catch (Exception rehydrateErr) {
                log.warn("Could not rehydrate alert state after ingest rollback: {}", rehydrateErr.getMessage());
            }

            retryAttempt = retryAttempt + 1;
            long shift = Math.min(30, retryAttempt - 1);
            long backoffMs = Math.min(props.maxBackoffMs(), props.initialBackoffMs() * (1L << shift));
            nextRetryAfter = clock.instant().plusMillis(backoffMs);

            String reason = classifyRetryReason(ex);
            log.warn("INGEST_RETRY reason={} attempt={} backoff_ms={} error={}",
                    reason, retryAttempt, backoffMs, ex.getMessage());

            if (healthMonitor != null) {
                healthMonitor.onIngestRetry(reason, retryAttempt, backoffMs);
            }
            throw ex;
        }
    }

    private @Nullable BatchCommitPayload executeBatchInTransaction() {
        // shortcut: no batch limit in phase 1, add LIMIT 500 per §11 for production
        String claimSql = skipLockedSupported
                ? "SELECT id, item_id, num_value, str_value, quality, item_ts, inserted_at "
                        + "FROM telemetry_landing WHERE ingested_at IS NULL ORDER BY id FOR UPDATE SKIP LOCKED"
                : "SELECT id, item_id, num_value, str_value, quality, item_ts, inserted_at "
                        + "FROM telemetry_landing WHERE ingested_at IS NULL ORDER BY id FOR UPDATE";

        List<LandingRow> claimed = jdbcTemplate.query(claimSql, (rs, rowNum) -> new LandingRow(
                rs.getLong("id"),
                rs.getString("item_id"),
                rs.getObject("num_value") != null ? ((Number) rs.getObject("num_value")).doubleValue() : null,
                rs.getString("str_value"),
                rs.getObject("quality") != null ? ((Number) rs.getObject("quality")).intValue() : null,
                rs.getObject("item_ts", LocalDateTime.class),
                rs.getTimestamp("inserted_at")));

        if (claimed.isEmpty()) {
            return null;
        }

        List<UnknownItemRow> unknownRows = new ArrayList<>();
        Map<DedupKey, ParsedReading> deduplicated = new LinkedHashMap<>();
        Map<String, Integer> dedupCountsByDevice = new TreeMap<>();

        for (LandingRow row : claimed) {
            ParsedItemId parsedId = parseItemId(row.itemId());
            if (parsedId == null) {
                log.warn("UNKNOWN_ITEM id={} item_id={} reason=INVALID_ITEM_ID", row.id(), row.itemId());
                unknownRows.add(toUnknownRow(row, "INVALID_ITEM_ID"));
                continue;
            }
            DeviceKey deviceKey = parsedId.deviceKey();
            if (registryCache.findByDeviceKey(deviceKey).isEmpty()) {
                log.warn("UNKNOWN_ITEM id={} item_id={} reason=UNREGISTERED_DEVICE", row.id(), row.itemId());
                unknownRows.add(toUnknownRow(row, "UNREGISTERED_DEVICE"));
                continue;
            }

            long timestampMs = row.itemTs().atZone(itemTsZone).toInstant().toEpochMilli();
            boolean goodQuality = row.quality() == null || (row.quality() & 0xC0) == 0xC0;
            Object value = goodQuality ? resolveValue(row.numValue(), row.strValue()) : null;
            if (goodQuality && value == null) {
                log.warn("UNKNOWN_ITEM id={} item_id={} reason=EMPTY_VALUE", row.id(), row.itemId());
                unknownRows.add(toUnknownRow(row, "EMPTY_VALUE"));
                continue;
            }

            ParsedReading reading = new ParsedReading(
                    row.id(), deviceKey, parsedId.tagName(), value, goodQuality, timestampMs);
            DedupKey dedupKey = new DedupKey(deviceKey, timestampMs, parsedId.tagName());
            if (deduplicated.put(dedupKey, reading) != null) {
                dedupCountsByDevice.merge(deviceKey.fullName(), 1, Integer::sum);
            }
        }

        if (!unknownRows.isEmpty()) {
            writeUnknownItemsDeadLetter(unknownRows);
        }

        int totalDedup = 0;
        for (Map.Entry<String, Integer> entry : dedupCountsByDevice.entrySet()) {
            totalDedup += entry.getValue();
            log.info("DEDUP_SKIPPED source=DATALOGGER_SF device={} rows={}", entry.getKey(), entry.getValue());
        }

        List<ParsedReading> sortedReadings = new ArrayList<>(deduplicated.values());
        sortedReadings.sort(Comparator
                .comparing((ParsedReading r) -> r.deviceKey().fullName())
                .thenComparingLong(ParsedReading::timestampMs)
                .thenComparingLong(ParsedReading::id));

        Map<DeviceTsKey, List<TagReading>> grouped = new LinkedHashMap<>();
        for (ParsedReading r : sortedReadings) {
            grouped.computeIfAbsent(new DeviceTsKey(r.deviceKey(), r.timestampMs()), k -> new ArrayList<>())
                    .add(new TagReading(r.tagName(), r.value(), r.goodQuality(), r.timestampMs()));
        }

        Stage stage = ingestorSnapshotCache.beginStage();
        List<IngestRow> influxRows = new ArrayList<>();
        List<PendingEval> alertEvals = new ArrayList<>();
        Map<String, Integer> lateRowsByDevice = new LinkedHashMap<>();
        Map<String, Instant> oldestLateByDevice = new LinkedHashMap<>();
        Map<String, Long> latestSeqByDevice = new LinkedHashMap<>();
        Map<String, Set<Long>> seqSetByDevice = new LinkedHashMap<>();
        int staleReplays = 0;

        Instant evalNow = clock.instant();

        for (Map.Entry<DeviceTsKey, List<TagReading>> entry : grouped.entrySet()) {
            DeviceKey deviceKey = entry.getKey().deviceKey();
            long timestampMs = entry.getKey().timestampMs();
            List<TagReading> readings = entry.getValue();

            RegisteredDeviceMeta meta = registryCache.findByDeviceKey(deviceKey).orElse(null);
            PublishMode mode = (meta != null && meta.publishMode() != null)
                    ? meta.publishMode()
                    : PublishMode.ON_CHANGE;

            for (TagReading tr : readings) {
                if ("seq".equals(tr.tagName()) && tr.goodQuality() && tr.value() instanceof Number n) {
                    long seqVal = n.longValue();
                    latestSeqByDevice.put(deviceKey.fullName(), seqVal);
                    seqSetByDevice.computeIfAbsent(deviceKey.fullName(), k -> new TreeSet<>()).add(seqVal);
                }
            }

            Instant readingTs = Instant.ofEpochMilli(timestampMs);
            long lagSeconds = Math.max(0L, Duration.between(readingTs, evalNow).getSeconds());
            if (lagSeconds > alertProperties.lateThresholdSeconds()) {
                String name = deviceKey.fullName();
                lateRowsByDevice.merge(name, readings.size(), Integer::sum);
                oldestLateByDevice.merge(name, readingTs, (a, b) -> a.isBefore(b) ? a : b);
            }

            MergeResult transition = stage.mergeAndGetTransition(deviceKey, readings, timestampMs);
            if (transition.staleReplay()) {
                staleReplays++;
                Map<String, Object> replayFields = buildIncomingFields(readings);
                if (!replayFields.isEmpty()) {
                    influxRows.add(new IngestRow(deviceKey, mode, replayFields, timestampMs, meta));
                }
                log.info("INGEST_STALE_NO_ALERT device={} ts={} tags={}",
                        deviceKey.fullName(), readingTs, readings.stream().map(TagReading::tagName).toList());
                continue;
            }

            Map<String, Object> fields = transition.currentTags();
            if (!transition.badQualityTags().isEmpty()) {
                fields = new LinkedHashMap<>(transition.currentTags());
                fields.put(TelemetryProcessingService.BAD_QUALITY_FIELD,
                        String.join(",", new TreeSet<>(transition.badQualityTags())));
            }
            if (!fields.isEmpty()) {
                influxRows.add(new IngestRow(deviceKey, mode, fields, timestampMs, meta));
                alertEvals.add(new PendingEval(deviceKey, mode, transition, timestampMs));
            }
        }

        for (Map.Entry<String, Integer> entry : lateRowsByDevice.entrySet()) {
            log.info("INGEST_LATE_DATA {} rows={} oldest={}",
                    entry.getKey(), entry.getValue(), oldestLateByDevice.get(entry.getKey()));
        }

        influxDb.writeSnapshotsSync(props.influxTable(), influxRows);

        if ("AFTER_INFLUX".equalsIgnoreCase(effectiveCrashPoint())) {
            throw new SimulatedCrashException("Simulated crash at AFTER_INFLUX");
        }

        if (props.evaluateAlerts()) {
            for (PendingEval eval : alertEvals) {
                alertEvaluationService.evaluateStrict(
                        eval.deviceKey(),
                        eval.mode(),
                        eval.transition().currentTags(),
                        eval.transition().previousTags(),
                        eval.timestampMs(),
                        eval.transition().badQualityTags());
            }
        }

        Timestamp ingestedTs = Timestamp.from(clock.instant());
        jdbcTemplate.batchUpdate(
                "UPDATE telemetry_landing SET ingested_at = ? WHERE id = ?",
                claimed,
                claimed.size(),
                (ps, row) -> {
                    ps.setTimestamp(1, ingestedTs);
                    ps.setLong(2, row.id());
                });

        if ("BEFORE_COMMIT".equalsIgnoreCase(effectiveCrashPoint())) {
            throw new SimulatedCrashException("Simulated crash at BEFORE_COMMIT");
        }

        Map<String, SeqSummary> seqWindows = new LinkedHashMap<>();
        seqSetByDevice.forEach((dev, set) -> {
            if (!set.isEmpty()) {
                long min = set.iterator().next();
                long max = ((TreeSet<Long>) set).last();
                seqWindows.put(dev, new SeqSummary(min, max, set.size()));
            }
        });

        IngestResult result = new IngestResult(
                claimed.size(),
                sortedReadings.size(),
                unknownRows.size(),
                totalDedup,
                influxRows.size(),
                staleReplays,
                false);
        return new BatchCommitPayload(stage, result, latestSeqByDevice, seqWindows);
    }

    private void writeUnknownItemsDeadLetter(List<UnknownItemRow> unknownRows) {
        synchronized (unknownDlqLock) {
            try {
                Path parent = unknownItemDeadLetterFile.toAbsolutePath().getParent();
                if (parent != null) {
                    Files.createDirectories(parent);
                }
                List<String> lines = new ArrayList<>(unknownRows.size());
                String receivedAt = clock.instant().toString();
                for (UnknownItemRow row : unknownRows) {
                    Map<String, Object> record = new LinkedHashMap<>();
                    record.put("receivedAt", receivedAt);
                    record.put("landingId", row.id());
                    record.put("itemId", row.itemId());
                    record.put("numValue", row.numValue());
                    record.put("strValue", row.strValue());
                    record.put("quality", row.quality());
                    record.put("itemTs", row.itemTs());
                    record.put("reason", row.reason());
                    lines.add(objectMapper.writeValueAsString(record));
                }
                Files.write(unknownItemDeadLetterFile, lines, StandardCharsets.UTF_8,
                        StandardOpenOption.CREATE, StandardOpenOption.APPEND);
            } catch (IOException io) {
                throw new UncheckedIOException(
                        "Cannot write unknown-item dead-letter file " + unknownItemDeadLetterFile, io);
            }
        }
    }

    private long queryPendingCountSafely() {
        try {
            Long pending = jdbcTemplate.queryForObject(
                    "SELECT COUNT(*) FROM telemetry_landing WHERE ingested_at IS NULL", Long.class);
            return pending != null ? pending : 0L;
        } catch (Exception ignored) {
            return 0L;
        }
    }

    private @Nullable String effectiveCrashPoint() {
        return crashPointOverride != null ? crashPointOverride : demoProps.crashPoint();
    }

    private static String classifyRetryReason(RuntimeException ex) {
        if (ex instanceof SimulatedCrashException) {
            return "CRASH_POINT";
        }
        if (ex instanceof DataAccessException) {
            return "POSTGRES_DOWN";
        }
        return "INFLUX_DOWN";
    }

    private record ParsedItemId(DeviceKey deviceKey, String tagName) {
    }

    private static @Nullable ParsedItemId parseItemId(@Nullable String itemId) {
        if (itemId == null || itemId.isBlank()) {
            return null;
        }
        String[] parts = itemId.trim().split("\\.");
        if (parts.length < 3 || parts[0].isBlank() || parts[1].isBlank() || parts[parts.length - 1].isBlank()) {
            return null;
        }
        return new ParsedItemId(new DeviceKey(parts[0], parts[1]), parts[parts.length - 1]);
    }

    private static UnknownItemRow toUnknownRow(LandingRow row, String reason) {
        return new UnknownItemRow(
                row.id(),
                row.itemId(),
                row.numValue(),
                row.strValue(),
                row.quality(),
                row.itemTs() != null ? row.itemTs().toString() : null,
                reason);
    }

    static @Nullable Object resolveValue(@Nullable Double numValue, @Nullable String strValue) {
        if (numValue != null) {
            return numValue;
        }
        if (strValue == null) {
            return null;
        }
        String trimmed = strValue.trim();
        if ("true".equalsIgnoreCase(trimmed)) {
            return Boolean.TRUE;
        }
        if ("false".equalsIgnoreCase(trimmed)) {
            return Boolean.FALSE;
        }
        try {
            return Double.parseDouble(trimmed);
        } catch (NumberFormatException ignored) {
            return strValue;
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
            fields.put(TelemetryProcessingService.BAD_QUALITY_FIELD, String.join(",", bad));
        }
        return fields;
    }

    private static Instant parseRowTime(Object rawTime) {
        if (rawTime instanceof Instant instant) {
            return instant;
        }
        if (rawTime != null) {
            try {
                return Instant.parse(rawTime.toString());
            } catch (Exception ignored) {
                return Instant.EPOCH;
            }
        }
        return Instant.EPOCH;
    }

    private static boolean detectSkipLockedSupport(JdbcTemplate jdbcTemplate) {
        DataSource ds = jdbcTemplate.getDataSource();
        if (ds == null) {
            return true;
        }
        try (Connection conn = ds.getConnection()) {
            String product = conn.getMetaData().getDatabaseProductName();
            return product == null || !product.toLowerCase().contains("h2");
        } catch (SQLException e) {
            return true;
        }
    }

    public int getCurrentRetryAttempt() {
        return retryAttempt;
    }

    public Instant getNextRetryAfter() {
        return nextRetryAfter;
    }

    public long getTotalRowsIngested() {
        return totalRowsIngested.get();
    }

    public long getTotalUnknownDeadLettered() {
        return totalUnknownDeadLettered.get();
    }

    public long getTotalDeduplicated() {
        return totalDeduplicated.get();
    }
}
