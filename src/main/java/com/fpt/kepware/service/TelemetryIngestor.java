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
    /**
     * A batch at least this big is a drain after an outage (steady demo traffic is ~24 rows/s), so its
     * per-batch lines (INGEST_BATCH, DEDUP_SKIPPED, INGEST_STALE_NO_ALERT) are logged at INFO; ordinary
     * batches log them at DEBUG so the demo log stays readable.
     * shortcut: fixed row count tuned for the 4-asset demo, make it configurable before production
     */
    static final int NOTABLE_BATCH_ROWS = 100;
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
            boolean skippedDueToBackoff,
            int lateRows,
            boolean notable
    ) {
        public static IngestResult empty() {
            return new IngestResult(0, 0, 0, 0, 0, 0, false, 0, false);
        }

        public static IngestResult skippedBackoff() {
            return new IngestResult(0, 0, 0, 0, 0, 0, true, 0, false);
        }
    }

    private record LandingRow(
            long id,
            String source,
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
            String source,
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
            Map<String, SeqSummary> seqWindowsByDevice,
            Map<String, GapFill> gapFillsByDevice
    ) {
    }

    /** reading_key's identity of one reading: the same on both paths when timestamps match (spike S1b). */
    private record ReadingId(String itemId, LocalDateTime itemTs) {
    }

    /** The copy of a reading that was stored first (from this batch or an earlier one). */
    private record StoredCopy(String source, @Nullable Double numValue, @Nullable String strValue,
                              @Nullable Integer quality) {
    }

    /** Readings stored from DATALOGGER while the MQTT path was down, per device (for GAP_FILLED). */
    record GapFill(int rows, Instant from, Instant to, @Nullable Long minSeq, @Nullable Long maxSeq) {
        GapFill merge(GapFill o) {
            return new GapFill(rows + o.rows,
                    from.isBefore(o.from) ? from : o.from,
                    to.isAfter(o.to) ? to : o.to,
                    minSeq == null ? o.minSeq : (o.minSeq == null ? minSeq : Math.min(minSeq, o.minSeq)),
                    maxSeq == null ? o.maxSeq : (o.maxSeq == null ? maxSeq : Math.max(maxSeq, o.maxSeq)));
        }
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
    /** Gap fills since the MQTT path went down; logged as GAP_FILLED once it is back. Only touched after commit. */
    private final Map<String, GapFill> openGapFills = new TreeMap<>();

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
            recordGapFills(payload.gapFillsByDevice());

            logAt(r.notable(), "INGEST_BATCH rows={} snapshots={} unknown={} dedup={} late={} table={}",
                    r.claimedRows(), r.snapshotsWritten(), r.unknownRows(), r.deduplicatedRows(),
                    r.lateRows(), props.influxTable());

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
        // Reorder window: leave rows younger than reorder-window-ms for the next tick, so the MQTT and
        // DataLogger copies of a reading (and a gap-filling reading and its neighbours) are claimed together.
        boolean useWindow = props.reorderWindowMs() > 0;
        String claimSql = "SELECT id, source, item_id, num_value, str_value, quality, item_ts, inserted_at "
                + "FROM telemetry_landing WHERE ingested_at IS NULL"
                + (useWindow ? " AND inserted_at <= ?" : "")
                + " ORDER BY id FOR UPDATE" + (skipLockedSupported ? " SKIP LOCKED" : "");
        Object[] claimArgs = useWindow
                ? new Object[] {Timestamp.from(clock.instant().minusMillis(props.reorderWindowMs()))}
                : new Object[0];
        // Sampled once per batch: DATALOGGER readings stored while MQTT is down are gap fills.
        boolean mqttDown = healthMonitor != null
                && healthMonitor.getPathState(PipelineHealthMonitor.PathName.LIVE) == PipelineHealthMonitor.PathState.DOWN;

        List<LandingRow> claimed = jdbcTemplate.query(claimSql, (rs, rowNum) -> new LandingRow(
                rs.getLong("id"),
                rs.getString("source") != null ? rs.getString("source") : "DATALOGGER",
                rs.getString("item_id"),
                rs.getObject("num_value") != null ? ((Number) rs.getObject("num_value")).doubleValue() : null,
                rs.getString("str_value"),
                rs.getObject("quality") != null ? ((Number) rs.getObject("quality")).intValue() : null,
                rs.getObject("item_ts", LocalDateTime.class),
                rs.getTimestamp("inserted_at")), claimArgs);

        if (claimed.isEmpty()) {
            return null;
        }

        // Cross-path duplicate check (design §4.3): the first stored copy of (item_id, item_ts) wins.
        Set<Long> duplicateIds = markDuplicates(claimed, retryAttempt > 0 || claimed.size() >= NOTABLE_BATCH_ROWS);

        // Retrying after a failure, or a big backlog: this batch is a drain worth showing at INFO.
        boolean notable = retryAttempt > 0 || claimed.size() >= NOTABLE_BATCH_ROWS;
        List<UnknownItemRow> unknownRows = new ArrayList<>();
        Map<DedupKey, ParsedReading> deduplicated = new LinkedHashMap<>();
        int sameTagSameTs = 0;

        for (LandingRow row : claimed) {
            if (duplicateIds.contains(row.id())) {
                continue;
            }
            ParsedItemId parsedId = parseItemId(row.itemId());
            if (parsedId == null) {
                log.debug("UNKNOWN_ITEM id={} item_id={} reason=INVALID_ITEM_ID", row.id(), row.itemId());
                unknownRows.add(toUnknownRow(row, "INVALID_ITEM_ID"));
                continue;
            }
            DeviceKey deviceKey = parsedId.deviceKey();
            if (registryCache.findByDeviceKey(deviceKey).isEmpty()) {
                log.debug("UNKNOWN_ITEM id={} item_id={} reason=UNREGISTERED_DEVICE", row.id(), row.itemId());
                unknownRows.add(toUnknownRow(row, "UNREGISTERED_DEVICE"));
                continue;
            }

            long timestampMs = row.itemTs().atZone(itemTsZone).toInstant().toEpochMilli();
            boolean goodQuality = row.quality() == null || (row.quality() & 0xC0) == 0xC0;
            Object value = goodQuality ? resolveValue(row.numValue(), row.strValue()) : null;
            if (goodQuality && value == null) {
                log.debug("UNKNOWN_ITEM id={} item_id={} reason=EMPTY_VALUE", row.id(), row.itemId());
                unknownRows.add(toUnknownRow(row, "EMPTY_VALUE"));
                continue;
            }

            ParsedReading reading = new ParsedReading(
                    row.id(), row.source(), deviceKey, parsedId.tagName(), value, goodQuality, timestampMs);
            // Two different item ids naming the same tag (e.g. with and without the group): keep one.
            DedupKey dedupKey = new DedupKey(deviceKey, timestampMs, parsedId.tagName());
            if (deduplicated.putIfAbsent(dedupKey, reading) != null) {
                sameTagSameTs++;
            }
        }

        if (!unknownRows.isEmpty()) {
            writeUnknownItemsDeadLetter(unknownRows);
            // One line per device and reason instead of one per row; the rows are in the dead-letter file.
            Map<String, Integer> unknownByDeviceAndReason = new TreeMap<>();
            for (UnknownItemRow u : unknownRows) {
                unknownByDeviceAndReason.merge(devicePrefix(u.itemId()) + " reason=" + u.reason(), 1, Integer::sum);
            }
            unknownByDeviceAndReason.forEach((key, count) -> log.warn(
                    "UNKNOWN_ITEM device={} rows={} (not stored in InfluxDB, kept in {})",
                    key, count, unknownItemDeadLetterFile));
        }

        int totalDedup = duplicateIds.size() + sameTagSameTs;

        List<ParsedReading> sortedReadings = new ArrayList<>(deduplicated.values());
        sortedReadings.sort(Comparator
                .comparing((ParsedReading r) -> r.deviceKey().fullName())
                .thenComparingLong(ParsedReading::timestampMs)
                .thenComparingLong(ParsedReading::id));

        Map<String, GapFill> gapFills = new TreeMap<>();
        if (mqttDown) {
            for (ParsedReading r : sortedReadings) {
                if (!"DATALOGGER".equals(r.source())) {
                    continue;
                }
                Instant ts = Instant.ofEpochMilli(r.timestampMs());
                Long seq = "seq".equals(r.tagName()) && r.value() instanceof Number n ? n.longValue() : null;
                gapFills.merge(r.deviceKey().fullName(),
                        new GapFill("seq".equals(r.tagName()) ? 1 : 0, ts, ts, seq, seq), GapFill::merge);
            }
        }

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
        Map<String, int[]> staleRowsByDevice = new TreeMap<>();
        Map<String, Instant[]> staleRangeByDevice = new TreeMap<>();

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
                String staleDevice = deviceKey.fullName();
                staleRowsByDevice.computeIfAbsent(staleDevice, k -> new int[1])[0] += readings.size();
                staleRangeByDevice.merge(staleDevice, new Instant[] {readingTs, readingTs}, (a, b) -> new Instant[] {
                        a[0].isBefore(b[0]) ? a[0] : b[0], a[1].isAfter(b[1]) ? a[1] : b[1]});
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

        int lateRowsTotal = 0;
        for (Map.Entry<String, Integer> entry : lateRowsByDevice.entrySet()) {
            lateRowsTotal += entry.getValue();
            log.info("INGEST_LATE_DATA {} rows={} oldest={}",
                    entry.getKey(), entry.getValue(), oldestLateByDevice.get(entry.getKey()));
        }
        boolean notableBatch = notable || lateRowsTotal > 0;
        // Stored in InfluxDB, but older than the device's newest snapshot, so no alert evaluation.
        staleRowsByDevice.forEach((device, rows) -> logAt(notableBatch,
                "INGEST_STALE_NO_ALERT device={} rows={} from={} to={}",
                device, rows[0], staleRangeByDevice.get(device)[0], staleRangeByDevice.get(device)[1]));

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
                "UPDATE telemetry_landing SET ingested_at = ?, duplicate = ? WHERE id = ?",
                claimed,
                claimed.size(),
                (ps, row) -> {
                    ps.setTimestamp(1, ingestedTs);
                    ps.setBoolean(2, duplicateIds.contains(row.id()));
                    ps.setLong(3, row.id());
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
                false,
                lateRowsTotal,
                notableBatch);
        return new BatchCommitPayload(stage, result, latestSeqByDevice, seqWindows, gapFills);
    }

    /**
     * Records every new reading in {@code reading_key} and returns the ids of claimed rows that are a
     * second copy of an already stored reading (earlier in this batch, or in an earlier batch). Claimed rows
     * are in id order, so the copy that landed first wins. Inside the batch transaction: a rollback also
     * rolls back the keys.
     */
    private Set<Long> markDuplicates(List<LandingRow> claimed, boolean notable) {
        Map<ReadingId, StoredCopy> stored = loadStoredCopies(claimed);
        Set<Long> duplicateIds = new java.util.HashSet<>();
        List<LandingRow> newKeys = new ArrayList<>();
        Map<String, Integer> skippedBySourceAndDevice = new TreeMap<>();
        Map<String, int[]> mismatchCountByItem = new TreeMap<>();
        Map<String, String> mismatchExampleByItem = new TreeMap<>();

        for (LandingRow row : claimed) {
            ReadingId key = new ReadingId(row.itemId(), row.itemTs());
            StoredCopy first = stored.get(key);
            if (first == null) {
                stored.put(key, new StoredCopy(row.source(), row.numValue(), row.strValue(), row.quality()));
                newKeys.add(row);
                continue;
            }
            duplicateIds.add(row.id());
            skippedBySourceAndDevice.merge(row.source() + " device=" + devicePrefix(row.itemId()), 1, Integer::sum);
            if (!sameReading(first, row)) {
                mismatchCountByItem.computeIfAbsent(row.itemId(), k -> new int[1])[0]++;
                mismatchExampleByItem.putIfAbsent(row.itemId(), "item_ts=" + row.itemTs()
                        + " kept=" + first.source() + ":" + describe(first.numValue(), first.strValue(), first.quality())
                        + " skipped=" + row.source() + ":" + describe(row.numValue(), row.strValue(), row.quality()));
            }
        }

        if (!newKeys.isEmpty()) {
            // A primary-key violation here means a concurrent writer: the batch rolls back and retries.
            jdbcTemplate.batchUpdate(
                    "INSERT INTO reading_key (item_id, item_ts, source, landing_id) VALUES (?, ?, ?, ?)",
                    newKeys, newKeys.size(), (ps, row) -> {
                        ps.setString(1, row.itemId());
                        ps.setObject(2, row.itemTs());
                        ps.setString(3, row.source());
                        ps.setLong(4, row.id());
                    });
        }

        // Steady state: every reading has a second copy, so this is DEBUG unless the batch is a drain.
        skippedBySourceAndDevice.forEach((key, count) ->
                logAt(notable, "DEDUP_SKIPPED source={} rows={}", key, count));
        mismatchCountByItem.forEach((itemId, count) -> log.warn(
                "DEDUP_VALUE_MISMATCH item_id={} rows={} {} (first copy kept; both rows stay in telemetry_landing)",
                itemId, count[0], mismatchExampleByItem.get(itemId)));
        return duplicateIds;
    }

    /** Already stored copies of the claimed readings, read from reading_key (one query per batch). */
    private Map<ReadingId, StoredCopy> loadStoredCopies(List<LandingRow> claimed) {
        Set<String> itemIds = new TreeSet<>();
        LocalDateTime minTs = null;
        LocalDateTime maxTs = null;
        for (LandingRow row : claimed) {
            itemIds.add(row.itemId());
            minTs = minTs == null || row.itemTs().isBefore(minTs) ? row.itemTs() : minTs;
            maxTs = maxTs == null || row.itemTs().isAfter(maxTs) ? row.itemTs() : maxTs;
        }
        // shortcut: one IN list per batch (fine for the 4-asset demo), chunk it once batches are limited (§11)
        String placeholders = String.join(",", java.util.Collections.nCopies(itemIds.size(), "?"));
        List<Object> args = new ArrayList<>();
        args.add(minTs);
        args.add(maxTs);
        args.addAll(itemIds);
        Map<ReadingId, StoredCopy> stored = new java.util.HashMap<>();
        jdbcTemplate.query(
                "SELECT rk.item_id, rk.item_ts, rk.source, tl.num_value, tl.str_value, tl.quality "
                        + "FROM reading_key rk LEFT JOIN telemetry_landing tl ON tl.id = rk.landing_id "
                        + "WHERE rk.item_ts BETWEEN ? AND ? AND rk.item_id IN (" + placeholders + ")",
                rs -> {
                    stored.put(
                            new ReadingId(rs.getString(1), rs.getObject(2, LocalDateTime.class)),
                            new StoredCopy(rs.getString(3),
                                    rs.getObject(4) != null ? ((Number) rs.getObject(4)).doubleValue() : null,
                                    rs.getString(5),
                                    rs.getObject(6) != null ? ((Number) rs.getObject(6)).intValue() : null));
                },
                args.toArray());
        return stored;
    }

    /**
     * Whether two copies carry the same reading. DataLogger writes values as text with about 6 significant
     * digits (33.2627 vs MQTT 33.2626991), so numbers match within a relative 1e-5.
     */
    static boolean sameReading(StoredCopy first, LandingRow second) {
        boolean goodA = first.quality() == null || (first.quality() & 0xC0) == 0xC0;
        boolean goodB = second.quality() == null || (second.quality() & 0xC0) == 0xC0;
        if (goodA != goodB) {
            return false;
        }
        if (!goodA) {
            return true;
        }
        if (first.numValue() == null && first.strValue() == null) {
            return true; // the first copy's landing row is gone (housekeeping): nothing to compare
        }
        return sameValue(resolveValue(first.numValue(), first.strValue()),
                resolveValue(second.numValue(), second.strValue()));
    }

    static boolean sameValue(@Nullable Object a, @Nullable Object b) {
        if (a == null || b == null) {
            return a == b;
        }
        Double da = asNumber(a);
        Double db = asNumber(b);
        if (da != null && db != null) {
            double scale = Math.max(1.0, Math.max(Math.abs(da), Math.abs(db)));
            return Math.abs(da - db) <= 1e-5 * scale;
        }
        return String.valueOf(a).trim().equalsIgnoreCase(String.valueOf(b).trim());
    }

    private static @Nullable Double asNumber(Object v) {
        if (v instanceof Number n) {
            return n.doubleValue();
        }
        if (v instanceof Boolean b) {
            return b ? 1.0 : 0.0;
        }
        return null;
    }

    private static String describe(@Nullable Double num, @Nullable String str, @Nullable Integer quality) {
        Object value = num != null ? num : str;
        return quality != null && (quality & 0xC0) != 0xC0 ? "bad(" + quality + ")" : String.valueOf(value);
    }

    /** After commit: collect gap fills while MQTT is down, log them once it is back. */
    private synchronized void recordGapFills(Map<String, GapFill> batchGapFills) {
        batchGapFills.forEach((device, fill) -> openGapFills.merge(device, fill, GapFill::merge));
        boolean mqttDown = healthMonitor != null
                && healthMonitor.getPathState(PipelineHealthMonitor.PathName.LIVE) == PipelineHealthMonitor.PathState.DOWN;
        if (mqttDown || openGapFills.isEmpty()) {
            return;
        }
        openGapFills.forEach((device, fill) -> log.info(
                "GAP_FILLED device={} from={} to={} seq={}..{} seq_rows={} source=DATALOGGER",
                device, fill.from(), fill.to(),
                fill.minSeq() != null ? fill.minSeq() : "-", fill.maxSeq() != null ? fill.maxSeq() : "-",
                fill.rows()));
        openGapFills.clear();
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

    private static void logAt(boolean info, String format, Object... args) {
        if (info) {
            log.info(format, args);
        } else {
            log.debug(format, args);
        }
    }

    private static String devicePrefix(@Nullable String itemId) {
        if (itemId == null || itemId.isBlank()) {
            return "?";
        }
        String[] parts = itemId.trim().split("\\.");
        return parts.length >= 2 ? parts[0] + "." + parts[1] : parts[0];
    }

    /**
     * Backlog for the health monitor: pending rows older than the reorder window (ready but not yet ingested).
     * Rows inside the window are normal waiting, not a backlog (~200 in the 4-asset demo).
     */
    private long queryPendingCountSafely() {
        try {
            Long pending = props.reorderWindowMs() > 0
                    ? jdbcTemplate.queryForObject(
                            "SELECT COUNT(*) FROM telemetry_landing WHERE ingested_at IS NULL AND inserted_at <= ?",
                            Long.class, Timestamp.from(clock.instant().minusMillis(props.reorderWindowMs())))
                    : jdbcTemplate.queryForObject(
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
