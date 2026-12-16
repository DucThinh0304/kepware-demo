package com.fpt.kepware.service;

import java.sql.Types;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

import com.fpt.kepware.config.DataLoggerProperties;
import com.fpt.kepware.service.KepwarePayloadParser.DeviceKey;
import com.fpt.kepware.service.KepwarePayloadParser.ParsedPayload;
import com.fpt.kepware.service.KepwarePayloadParser.TagReading;

import jakarta.annotation.PreDestroy;

import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * MQTT side of the v7 inbox: turns one parsed MQTT message into {@code telemetry_landing} rows
 * ({@code source='MQTT'}) inside one PostgreSQL transaction. The caller acks the MQTT message only after
 * {@link #storeUntilCommitted} returns {@code true}.
 *
 * <p>While PostgreSQL is unavailable the insert is retried here with backoff, holding the message
 * un-acked, so the broker keeps it (and everything queued behind it) for this persistent session. Nothing
 * is dropped: on shutdown the method gives up without an ack and the broker redelivers on the next start.
 */
@Service
public class MqttLandingInbox {

    private static final Logger log = LoggerFactory.getLogger(MqttLandingInbox.class);

    public static final String SOURCE = "MQTT";
    /** OPC DA quality codes, the same scale DataLogger writes. */
    public static final int QUALITY_GOOD = 192;
    public static final int QUALITY_BAD = 0;
    /** Tag group used by the 1:1 onboarding convention when a payload does not carry the full tag path. */
    static final String DEFAULT_GROUP = "Monitored";

    private static final String INSERT_SQL =
            "INSERT INTO telemetry_landing (item_id, num_value, str_value, quality, item_ts, source) "
                    + "VALUES (?, ?, ?, ?, ?, ?)";
    private static final long SLEEP_SLICE_MS = 100L;

    /** One landing row built from one MQTT tag value. */
    public record LandingRow(
            String itemId,
            @Nullable Double numValue,
            @Nullable String strValue,
            int quality,
            LocalDateTime itemTs
    ) {
    }

    @FunctionalInterface
    interface Sleeper {
        void sleep(long millis) throws InterruptedException;
    }

    private final @Nullable JdbcTemplate jdbcTemplate;
    private final @Nullable TransactionTemplate transactionTemplate;
    private final ZoneId itemTsZone;
    private final long initialBackoffMs;
    private final long maxBackoffMs;

    private volatile Sleeper sleeper = Thread::sleep;
    private volatile boolean stopping;
    private volatile boolean blocked;

    private final AtomicLong rowsInserted = new AtomicLong();
    private final AtomicLong messagesStored = new AtomicLong();
    private final AtomicLong failedAttempts = new AtomicLong();

    @Autowired
    public MqttLandingInbox(
            JdbcTemplate jdbcTemplate,
            TransactionTemplate transactionTemplate,
            DataLoggerProperties props) {
        this.jdbcTemplate = jdbcTemplate;
        this.transactionTemplate = transactionTemplate;
        this.itemTsZone = ZoneId.of(props.itemTsZone());
        this.initialBackoffMs = props.initialBackoffMs();
        this.maxBackoffMs = props.maxBackoffMs();
    }

    /** For unit tests that override {@link #insertRows}; no database. */
    MqttLandingInbox(DataLoggerProperties props) {
        this.jdbcTemplate = null;
        this.transactionTemplate = null;
        this.itemTsZone = ZoneId.of(props.itemTsZone());
        this.initialBackoffMs = props.initialBackoffMs();
        this.maxBackoffMs = props.maxBackoffMs();
    }

    void setSleeper(Sleeper sleeper) {
        this.sleeper = sleeper;
    }

    /**
     * Inserts every reading of {@code parsed} as landing rows and commits, retrying with backoff
     * (initial → max, doubling) until the commit succeeds.
     *
     * @return {@code true} once committed (the caller may ack); {@code false} only when the app is stopping
     *         or the thread was interrupted, in which case the caller must NOT ack
     */
    public boolean storeUntilCommitted(String topic, ParsedPayload parsed) {
        List<LandingRow> rows = toRows(parsed);
        if (rows.isEmpty()) {
            return true;
        }
        int attempt = 0;
        while (true) {
            if (stopping) {
                log.warn("MQTT_INBOX status=NOT_ACKED topic={} rows={} reason=SHUTDOWN (broker redelivers on restart)",
                        topic, rows.size());
                return false;
            }
            try {
                insertRows(rows);
                rowsInserted.addAndGet(rows.size());
                messagesStored.incrementAndGet();
                if (attempt > 0) {
                    blocked = false;
                    log.info("MQTT_INBOX status=RECOVERED topic={} rows={} attempts={}", topic, rows.size(), attempt + 1);
                } else {
                    log.debug("MQTT_INBOX status=INSERTED topic={} rows={}", topic, rows.size());
                }
                return true;
            } catch (RuntimeException e) {
                attempt++;
                failedAttempts.incrementAndGet();
                blocked = true;
                long shift = Math.min(30, attempt - 1);
                long backoffMs = Math.min(maxBackoffMs, initialBackoffMs * (1L << shift));
                log.warn("MQTT_INBOX status=NOT_ACKED topic={} rows={} attempt={} backoff_ms={} error={}",
                        topic, rows.size(), attempt, backoffMs, e.getMessage());
                if (!sleepUnlessStopping(backoffMs)) {
                    log.warn("MQTT_INBOX status=NOT_ACKED topic={} rows={} reason=SHUTDOWN (broker redelivers on restart)",
                            topic, rows.size());
                    return false;
                }
            }
        }
    }

    /** Inserts all rows in one transaction. Throws if they are not committed. */
    protected void insertRows(List<LandingRow> rows) {
        if (jdbcTemplate == null || transactionTemplate == null) {
            throw new IllegalStateException("MQTT landing inbox has no database configured");
        }
        transactionTemplate.executeWithoutResult(status -> jdbcTemplate.batchUpdate(
                INSERT_SQL, rows, rows.size(), (ps, row) -> {
                    ps.setString(1, row.itemId());
                    if (row.numValue() != null) {
                        ps.setDouble(2, row.numValue());
                    } else {
                        ps.setNull(2, Types.DOUBLE);
                    }
                    if (row.strValue() != null) {
                        ps.setString(3, row.strValue());
                    } else {
                        ps.setNull(3, Types.VARCHAR);
                    }
                    ps.setInt(4, row.quality());
                    ps.setObject(5, row.itemTs());
                    ps.setString(6, SOURCE);
                }));
    }

    /** One landing row per tag value; {@code item_ts} is the value's own Kepware timestamp {@code t}. */
    List<LandingRow> toRows(ParsedPayload parsed) {
        List<LandingRow> rows = new ArrayList<>();
        for (Map.Entry<DeviceKey, List<TagReading>> entry : parsed.readingsByDevice().entrySet()) {
            DeviceKey deviceKey = entry.getKey();
            for (TagReading reading : entry.getValue()) {
                LocalDateTime itemTs = LocalDateTime.ofInstant(
                        Instant.ofEpochMilli(reading.timestampMs()), itemTsZone);
                String itemId = itemIdFor(deviceKey, reading);
                if (!reading.goodQuality()) {
                    rows.add(new LandingRow(itemId, null, null, QUALITY_BAD, itemTs));
                    continue;
                }
                Object value = reading.value();
                if (value instanceof Number n) {
                    rows.add(new LandingRow(itemId, n.doubleValue(), null, QUALITY_GOOD, itemTs));
                } else {
                    // Booleans land as "true"/"false"; TelemetryIngestor.resolveValue turns them back into Boolean.
                    rows.add(new LandingRow(itemId, null, String.valueOf(value), QUALITY_GOOD, itemTs));
                }
            }
        }
        return rows;
    }

    static String itemIdFor(DeviceKey deviceKey, TagReading reading) {
        String itemId = reading.itemId();
        if (itemId != null && !itemId.isBlank()) {
            return itemId;
        }
        return deviceKey.channel() + "." + deviceKey.device() + "." + DEFAULT_GROUP + "." + reading.tagName();
    }

    private boolean sleepUnlessStopping(long millis) {
        long remaining = millis;
        try {
            while (remaining > 0) {
                if (stopping) {
                    return false;
                }
                long slice = Math.min(SLEEP_SLICE_MS, remaining);
                sleeper.sleep(slice);
                remaining -= slice;
            }
            return !stopping;
        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    /** Stops retrying: a message still waiting for PostgreSQL is left un-acked for the broker to redeliver. */
    @PreDestroy
    public void stop() {
        stopping = true;
    }

    /** True while the last insert attempt failed and a message is being held un-acked. */
    public boolean isBlocked() {
        return blocked;
    }

    public long getRowsInserted() {
        return rowsInserted.get();
    }

    public long getMessagesStored() {
        return messagesStored.get();
    }

    public long getFailedAttempts() {
        return failedAttempts.get();
    }
}
