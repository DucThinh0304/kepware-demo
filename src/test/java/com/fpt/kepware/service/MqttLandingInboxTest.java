package com.fpt.kepware.service;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.LocalDateTime;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import com.fpt.kepware.dto.PublishMode;
import com.fpt.kepware.service.KepwarePayloadParser.DeviceKey;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;

/** MQTT inbox against H2: insert, commit, then ack; never ack while the insert fails. */
@SpringBootTest(properties = {
        "mqtt.enabled=false",
        "mqtt.external.enabled=false",
        "influxdb.enabled=false",
        "opcua.enabled=false",
        "datalogger.enabled=false"
})
class MqttLandingInboxTest {

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @Autowired
    private MqttLandingInbox inbox;

    @Autowired
    private TelemetryProcessingService processor;

    @Autowired
    private DeviceSnapshotCache liveSnapshotCache;

    @BeforeEach
    void setUp() {
        LandingTestSchema.createAndTruncate(jdbcTemplate);
        liveSnapshotCache.clear();
        inbox.setSleeper(Thread::sleep);
    }

    @Test
    void storesEachValueWithItsOwnTimestampAndFullTagPathThenAcks() {
        // Publish time 10:00:06.000 differs from the values' own times: item_ts must use each value's t.
        String payload = """
                {"timestamp": 1765879206000, "values": [
                  {"id": "SN001.DEMO01.Monitored.temperature", "v": 81.2, "q": true, "t": 1765879205500},
                  {"id": "SN001.DEMO01.Monitored.running", "v": true, "q": true, "t": 1765879205500},
                  {"id": "SN001.DEMO01.Monitored.pressure", "v": 0, "q": false, "t": 1765879205750}
                ]}
                """;
        AtomicBoolean acked = new AtomicBoolean();

        processor.processMessage("kepware/cycle", PublishMode.CYCLE, payload, () -> acked.set(true));

        assertThat(acked).isTrue();
        List<Map<String, Object>> rows = jdbcTemplate.queryForList(
                "SELECT item_id, num_value, str_value, quality, item_ts, source, ingested_at "
                        + "FROM telemetry_landing ORDER BY item_id");
        assertThat(rows).hasSize(3);

        Map<String, Object> pressure = rows.get(0);
        assertThat(pressure.get("item_id")).isEqualTo("SN001.DEMO01.Monitored.pressure");
        assertThat(pressure.get("num_value")).isNull();
        assertThat(pressure.get("str_value")).isNull();
        assertThat(pressure.get("quality")).isEqualTo(MqttLandingInbox.QUALITY_BAD);
        assertThat(toLocal(pressure.get("item_ts"))).isEqualTo(LocalDateTime.parse("2025-12-16T10:00:05.750"));

        Map<String, Object> running = rows.get(1);
        assertThat(running.get("str_value")).isEqualTo("true");
        assertThat(TelemetryIngestor.resolveValue(null, (String) running.get("str_value"))).isEqualTo(Boolean.TRUE);

        Map<String, Object> temperature = rows.get(2);
        assertThat(temperature.get("item_id")).isEqualTo("SN001.DEMO01.Monitored.temperature");
        assertThat(((Number) temperature.get("num_value")).doubleValue()).isEqualTo(81.2);
        assertThat(temperature.get("quality")).isEqualTo(MqttLandingInbox.QUALITY_GOOD);
        assertThat(toLocal(temperature.get("item_ts"))).isEqualTo(LocalDateTime.parse("2025-12-16T10:00:05.500"));

        assertThat(rows).allSatisfy(r -> {
            assertThat(r.get("source")).isEqualTo("MQTT");
            assertThat(r.get("ingested_at")).isNull(); // waits for TelemetryIngestor
        });

        // Live view still updated (bad-quality tag removed from the snapshot, never carried forward).
        assertThat(liveSnapshotCache.getSnapshot(new DeviceKey("SN001", "DEMO01")))
                .get()
                .satisfies(s -> assertThat(s.tags())
                        .containsEntry("temperature", 81.2)
                        .containsEntry("running", true)
                        .doesNotContainKey("pressure"));
    }

    @Test
    void payloadWithoutFullTagPathUsesMonitoredGroup() {
        String thingWorx = """
                {"channel": "SN001", "device": "DEMO01", "timestamp": 1765879205500,
                 "properties": {"temperature": 70.5}}
                """;
        processor.processMessage("kepware/cycle", PublishMode.CYCLE, thingWorx, () -> { });

        assertThat(jdbcTemplate.queryForObject("SELECT item_id FROM telemetry_landing", String.class))
                .isEqualTo("SN001.DEMO01.Monitored.temperature");
    }

    @Test
    void holdsAckWhilePostgresInsertFailsAndAcksOnceItRecovers() {
        jdbcTemplate.execute("DROP TABLE telemetry_landing"); // PostgreSQL "down" for the inbox
        AtomicInteger sleeps = new AtomicInteger();
        AtomicBoolean acked = new AtomicBoolean();
        inbox.setSleeper(ms -> {
            // While waiting to retry, nothing may have been acked.
            assertThat(acked).isFalse();
            if (sleeps.incrementAndGet() == 3) {
                LandingTestSchema.createAndTruncate(jdbcTemplate); // PostgreSQL back
            }
        });
        long failuresBefore = inbox.getFailedAttempts();

        processor.processMessage("kepware/cycle", PublishMode.CYCLE, """
                {"timestamp": 1765879205500, "values": [
                  {"id": "SN001.DEMO01.Monitored.seq", "v": 51, "q": true, "t": 1765879205500}
                ]}
                """, () -> acked.set(true));

        assertThat(acked).isTrue();
        assertThat(inbox.getFailedAttempts()).isGreaterThan(failuresBefore);
        assertThat(inbox.isBlocked()).isFalse();
        assertThat(jdbcTemplate.queryForObject(
                "SELECT num_value FROM telemetry_landing WHERE item_id = 'SN001.DEMO01.Monitored.seq'",
                Double.class)).isEqualTo(51.0);
    }

    @Test
    void shutdownWhileInsertFailsLeavesMessageUnacked() {
        MqttLandingInbox failingInbox = new MqttLandingInbox(com.fpt.kepware.config.DataLoggerProperties.defaults()) {
            @Override
            protected void insertRows(List<LandingRow> rows) {
                throw new IllegalStateException("connection refused");
            }
        };
        failingInbox.setSleeper(ms -> failingInbox.stop()); // app shuts down during the backoff
        TelemetryProcessingService svc = new TelemetryProcessingService(
                new KepwarePayloadParser(new com.fasterxml.jackson.databind.ObjectMapper()),
                new DeviceSnapshotCache(), failingInbox, new com.fpt.kepware.config.TelemetryProperties(10, true));
        AtomicBoolean acked = new AtomicBoolean();

        svc.processMessage("kepware/cycle", PublishMode.CYCLE, """
                {"timestamp": 1765879205500, "values": [
                  {"id": "SN001.DEMO01.Monitored.seq", "v": 52, "q": true, "t": 1765879205500}
                ]}
                """, () -> acked.set(true));

        assertThat(acked).isFalse(); // the broker keeps it and redelivers on the next start
        assertThat(failingInbox.isBlocked()).isTrue();
    }

    private static LocalDateTime toLocal(Object value) {
        if (value instanceof java.sql.Timestamp ts) {
            return ts.toLocalDateTime();
        }
        return (LocalDateTime) value;
    }
}
