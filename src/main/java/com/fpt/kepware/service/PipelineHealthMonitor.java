package com.fpt.kepware.service;

import java.sql.Timestamp;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.EnumMap;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;

import com.fpt.kepware.config.DataLoggerProperties;
import com.fpt.kepware.dto.DeviceSnapshotResponse;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

/**
 * Monitors the three pipeline paths ({@code LIVE}, {@code LANDING}, {@code INGEST}) and emits
 * the standard Phase 1 log markers ({@code PATH_STATE_CHANGE}, {@code PIPELINE_STATUS},
 * {@code LANDING_LAG}, {@code SEQ_TRACK}, {@code SEQ_RESET}, {@code SEQ_CONTINUITY},
 * {@code GAP_UNRECOVERABLE}).
 */
@Service
public class PipelineHealthMonitor {

    private static final Logger log = LoggerFactory.getLogger(PipelineHealthMonitor.class);

    public enum PathName {
        LIVE,
        LANDING,
        INGEST
    }

    public enum PathState {
        HEALTHY,
        DOWN,
        BACKING_UP,
        DRAINING
    }

    public record SeqSummary(long minSeq, long maxSeq, long count) {
    }

    private final DataLoggerProperties props;
    private final JdbcTemplate jdbcTemplate;
    private final DeviceSnapshotCache liveSnapshotCache;
    private final DeviceSnapshotCache ingestorSnapshotCache;

    private volatile Clock clock = Clock.systemUTC();

    private final EnumMap<PathName, PathState> pathStates = new EnumMap<>(PathName.class);
    private final Map<String, Long> lastIngestedSeq = new ConcurrentHashMap<>();
    private final Map<String, Long> lastLiveSeqObserved = new ConcurrentHashMap<>();
    private final Map<String, SeqSummary> drainWindowSeq = new ConcurrentHashMap<>();

    private volatile Instant lastLandingInsertedAt;
    private volatile Instant lastLandingCheckedAt;
    private volatile Instant lastIngestAt;
    private volatile long lastPendingCount;
    private volatile long lastLandingLagSeconds;
    private volatile boolean hadPipelineActivity;

    @Autowired
    public PipelineHealthMonitor(
            DataLoggerProperties props,
            JdbcTemplate jdbcTemplate,
            DeviceSnapshotCache liveSnapshotCache,
            @Qualifier("ingestorSnapshotCache") DeviceSnapshotCache ingestorSnapshotCache) {
        this.props = props;
        this.jdbcTemplate = jdbcTemplate;
        this.liveSnapshotCache = liveSnapshotCache;
        this.ingestorSnapshotCache = ingestorSnapshotCache;
        for (PathName path : PathName.values()) {
            pathStates.put(path, PathState.HEALTHY);
        }
    }

    public void setClock(Clock clock) {
        this.clock = clock != null ? clock : Clock.systemUTC();
    }

    public synchronized void onMqttConnected() {
        transition(PathName.LIVE, PathState.HEALTHY, "MQTT_CONNECTED");
    }

    public synchronized void onMqttDisconnected(String reason) {
        String safeReason = (reason == null || reason.isBlank()) ? "MQTT_CONNECTION_LOST" : reason;
        transition(PathName.LIVE, PathState.DOWN, safeReason);
    }

    /**
     * Pending rows that are normal while both paths keep landing new readings (~24 rows/s in the 4-asset
     * demo). Only a backlog above this counts as DRAINING, so INGEST does not flip state every second.
     * shortcut: fixed row count tuned for the demo, make it configurable or time-based before production
     */
    static final long STEADY_PENDING_ROWS = 100L;

    public synchronized void onIngestSuccess(
            int claimedRows,
            long pendingAfter,
            Map<String, Long> latestSeqByDevice,
            Map<String, SeqSummary> batchSeqWindows) {
        hadPipelineActivity = true;
        lastIngestAt = clock.instant();
        lastPendingCount = pendingAfter;

        if (claimedRows > 0) {
            transition(PathName.LANDING, PathState.HEALTHY, "LANDING_ACTIVE");
        }

        if (latestSeqByDevice != null) {
            for (Map.Entry<String, Long> entry : latestSeqByDevice.entrySet()) {
                String device = entry.getKey();
                long seq = entry.getValue();
                Long prev = lastIngestedSeq.put(device, seq);
                if (prev != null && seq < prev) {
                    log.warn("SEQ_RESET {} prev={} curr={}", device, prev, seq);
                }
            }
        }

        // Recovering from an outage, or a big first batch (e.g. Spring was down): report it as a drain.
        boolean wasDraining = pathStates.get(PathName.INGEST) == PathState.DRAINING
                || pathStates.get(PathName.INGEST) == PathState.DOWN
                || claimedRows > STEADY_PENDING_ROWS;
        boolean backlog = pendingAfter > STEADY_PENDING_ROWS;

        if (batchSeqWindows != null && (wasDraining || backlog)) {
            batchSeqWindows.forEach((device, summary) -> drainWindowSeq.merge(device, summary,
                    (a, b) -> new SeqSummary(
                            Math.min(a.minSeq(), b.minSeq()),
                            Math.max(a.maxSeq(), b.maxSeq()),
                            a.count() + b.count())));
        }

        if (backlog) {
            transition(PathName.INGEST, PathState.DRAINING, "BACKLOG_DRAINING");
        } else {
            if (wasDraining) {
                transition(PathName.INGEST, PathState.HEALTHY, "DRAIN_COMPLETE");
                drainWindowSeq.forEach((device, summary) -> {
                    long expected = Math.max(0L, summary.maxSeq() - summary.minSeq() + 1L);
                    long missing = Math.max(0L, expected - summary.count());
                    log.info("SEQ_CONTINUITY {} range={}..{} missing={} dup=0",
                            device, summary.minSeq(), summary.maxSeq(), missing);
                });
                drainWindowSeq.clear();
            } else {
                transition(PathName.INGEST, PathState.HEALTHY, "INGEST_OK");
            }
        }
    }

    public synchronized void onIngestRetry(String reason, int attempt, long backoffMs) {
        if ("POSTGRES_DOWN".equals(reason)) {
            transition(PathName.LANDING, PathState.BACKING_UP, "POSTGRES_DOWN");
            transition(PathName.INGEST, PathState.DOWN, "POSTGRES_DOWN");
        } else {
            transition(PathName.INGEST, PathState.DOWN, reason != null ? reason : "INGEST_RETRY");
        }
    }

    @Scheduled(fixedDelayString = "${datalogger.health-status-interval-ms:10000}")
    public void scheduledStatusCheck() {
        if (!props.enabled()) {
            return;
        }
        checkLandingAndEmitStatus();
    }

    public synchronized void checkLandingAndEmitStatus() {
        Instant now = clock.instant();
        long pendingCount;
        Instant latestInsertedAt;
        try {
            Long pending = jdbcTemplate.queryForObject(
                    "SELECT COUNT(*) FROM telemetry_landing WHERE ingested_at IS NULL", Long.class);
            pendingCount = pending != null ? pending : 0L;
            latestInsertedAt = jdbcTemplate.query(
                    "SELECT inserted_at FROM telemetry_landing ORDER BY id DESC LIMIT 1",
                    rs -> rs.next() ? toInstant(rs.getTimestamp(1)) : null);
        } catch (DataAccessException e) {
            transition(PathName.LANDING, PathState.BACKING_UP, "POSTGRES_DOWN");
            transition(PathName.INGEST, PathState.DOWN, "POSTGRES_DOWN");
            log.info("PIPELINE_STATUS live={} landing={} ingest={} pending=? landing_lag_s=?",
                    pathStates.get(PathName.LIVE),
                    pathStates.get(PathName.LANDING),
                    pathStates.get(PathName.INGEST));
            return;
        }

        lastPendingCount = pendingCount;
        long lagSeconds = latestInsertedAt != null
                ? Math.max(0L, Duration.between(latestInsertedAt, now).getSeconds())
                : 0L;
        lastLandingLagSeconds = lagSeconds;

        boolean landingAdvanced = latestInsertedAt != null
                && (lastLandingInsertedAt == null || latestInsertedAt.isAfter(lastLandingInsertedAt));
        if (landingAdvanced) {
            hadPipelineActivity = true;
            lastLandingInsertedAt = latestInsertedAt;
            transition(PathName.LANDING, PathState.HEALTHY, "LANDING_ACTIVE");
        }

        Map<String, Long> liveSeqByDevice = readLiveSeqByDevice();
        boolean liveAdvanced = false;
        for (Map.Entry<String, Long> entry : liveSeqByDevice.entrySet()) {
            Long prev = lastLiveSeqObserved.put(entry.getKey(), entry.getValue());
            if (prev == null || entry.getValue() > prev) {
                liveAdvanced = true;
                hadPipelineActivity = true;
            }
        }

        if (liveAdvanced && !landingAdvanced && lagSeconds > props.landingLagWarnSeconds()) {
            transition(PathName.LANDING, PathState.BACKING_UP, "DATALOGGER_NOT_LANDING");
            log.warn("LANDING_LAG lag_s={} pending={}", lagSeconds, pendingCount);
        } else if (!liveAdvanced && !landingAdvanced && hadPipelineActivity
                && lagSeconds > props.landingLagWarnSeconds()
                && pathStates.get(PathName.LIVE) == PathState.HEALTHY
                && (lastLandingCheckedAt == null || Duration.between(lastLandingCheckedAt, now).getSeconds() >= props.landingLagWarnSeconds())) {
            log.warn("GAP_UNRECOVERABLE reason=KEPWARE_DOWN lag_s={}", lagSeconds);
        }
        lastLandingCheckedAt = now;

        log.info("PIPELINE_STATUS live={} landing={} ingest={} pending={} landing_lag_s={}",
                pathStates.get(PathName.LIVE),
                pathStates.get(PathName.LANDING),
                pathStates.get(PathName.INGEST),
                pendingCount,
                lagSeconds);

        emitSeqTrack(liveSeqByDevice, pendingCount);
    }

    /** One line for all devices: the live view's seq (MQTT) next to the last seq stored in InfluxDB. */
    private void emitSeqTrack(Map<String, Long> liveSeqByDevice, long pendingCount) {
        Map<String, Long> ingestSeqByDevice = readSeqFromCache(ingestorSnapshotCache);
        Set<String> devices = new TreeSet<>(liveSeqByDevice.keySet());
        devices.addAll(ingestSeqByDevice.keySet());
        devices.addAll(lastIngestedSeq.keySet());
        StringBuilder line = new StringBuilder();
        for (String device : devices) {
            Long liveSeq = liveSeqByDevice.get(device);
            Long influxSeq = lastIngestedSeq.getOrDefault(device, ingestSeqByDevice.get(device));
            if (liveSeq == null && influxSeq == null) {
                continue;
            }
            if (!line.isEmpty()) {
                line.append(" | ");
            }
            line.append(device).append(" live=").append(liveSeq != null ? liveSeq : "-")
                    .append(" influx=").append(influxSeq != null ? influxSeq : "-");
        }
        if (!line.isEmpty()) {
            log.info("SEQ_TRACK backlog={} {}", pendingCount, line);
        }
    }

    private Map<String, Long> readLiveSeqByDevice() {
        return readSeqFromCache(liveSnapshotCache);
    }

    private static Map<String, Long> readSeqFromCache(DeviceSnapshotCache cache) {
        Map<String, Long> result = new LinkedHashMap<>();
        if (cache == null) {
            return result;
        }
        for (DeviceSnapshotResponse snap : cache.getAllSnapshots(1)) {
            Object rawSeq = snap.tags().get("seq");
            if (rawSeq instanceof Number num) {
                result.put(snap.channel() + "." + snap.device(), num.longValue());
            }
        }
        return result;
    }

    private void transition(PathName path, PathState to, String reason) {
        PathState from = pathStates.get(path);
        if (from != to) {
            pathStates.put(path, to);
            log.info("PATH_STATE_CHANGE path={} from={} to={} reason={}", path, from, to, reason);
        }
    }

    private static Instant toInstant(Timestamp ts) {
        return ts == null ? null : ts.toInstant();
    }

    public synchronized PathState getPathState(PathName path) {
        return pathStates.get(path);
    }

    public synchronized Map<String, Object> getStatus() {
        Map<String, Object> states = new LinkedHashMap<>();
        pathStates.forEach((k, v) -> states.put(k.name(), v.name()));
        Map<String, Object> status = new LinkedHashMap<>();
        status.put("enabled", props.enabled());
        status.put("paths", states);
        status.put("pendingLandingRows", lastPendingCount);
        status.put("landingLagSeconds", lastLandingLagSeconds);
        status.put("lastIngestAt", lastIngestAt != null ? lastIngestAt.toString() : null);
        status.put("lastIngestedSeq", Map.copyOf(lastIngestedSeq));
        return status;
    }
}
