package com.fpt.kepware.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.http.HttpHeaders;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Timestamp;
import java.time.Clock;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fpt.kepware.config.AlertProperties;
import com.fpt.kepware.config.DataLoggerProperties;
import com.fpt.kepware.config.DemoProperties;
import com.fpt.kepware.config.ExternalMqttProperties;
import com.fpt.kepware.config.InfluxDbProperties;
import com.fpt.kepware.dto.PublishMode;
import com.fpt.kepware.dto.alert.AlertRule;
import com.fpt.kepware.dto.alert.AlertRuleRequest;
import com.fpt.kepware.dto.alert.AlertSeverity;
import com.fpt.kepware.dto.alert.AlertStatus;
import com.fpt.kepware.dto.alert.ConditionGroup;
import com.fpt.kepware.dto.alert.ConditionOperator;
import com.fpt.kepware.dto.alert.LogicalOperator;
import com.fpt.kepware.dto.alert.RuleType;
import com.fpt.kepware.dto.alert.SignalCondition;
import com.fpt.kepware.entity.AlertEventEntity;
import com.fpt.kepware.entity.ExternalMqttOutboxEntity;
import com.fpt.kepware.repository.AlertEventRepository;
import com.fpt.kepware.repository.ExternalMqttOutboxRepository;
import com.fpt.kepware.service.KepwarePayloadParser.DeviceKey;
import com.fpt.kepware.service.TelemetryIngestor.IngestResult;
import com.fpt.kepware.service.TelemetryIngestor.SimulatedCrashException;
import com.fpt.kepware.service.alert.AlertEvaluationService;
import com.fpt.kepware.service.alert.AlertRuleService;
import com.fpt.kepware.service.onboarding.DeviceRegistryCache;
import com.fpt.kepware.service.onboarding.DeviceRegistryCache.RegisteredDeviceMeta;
import com.influxdb.v3.client.InfluxDBApiHttpException;
import com.influxdb.v3.client.InfluxDBClient;
import com.influxdb.v3.client.Point;
import com.influxdb.v3.client.write.WritePrecision;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.ArgumentCaptor;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.web.context.WebApplicationContext;

@SpringBootTest(properties = {
        "mqtt.enabled=false",
        "mqtt.external.enabled=false",
        "influxdb.enabled=false",
        "opcua.enabled=false",
        "alerts.rules.auto-reload-enabled=false",
        "alerts.late-threshold-seconds=60",
        "datalogger.enabled=false"
})
@ExtendWith(OutputCaptureExtension.class)
class TelemetryIngestorTest {

    @TempDir
    static Path tempDir;

    @DynamicPropertySource
    static void overridePaths(DynamicPropertyRegistry registry) {
        registry.add("alerts.rules.directory", () -> tempDir.resolve("rules").toString());
        registry.add("alerts.storage.postgres-outbox-file", () -> tempDir.resolve("alerts-outbox.jsonl").toString());
        registry.add("alerts.storage.influx-dead-letter-file", () -> tempDir.resolve("alerts.lp").toString());
        registry.add("mqtt.external.disk-spool-file", () -> tempDir.resolve("external-outbox.jsonl").toString());
    }

    @Autowired
    private WebApplicationContext webApplicationContext;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @Autowired
    private TransactionTemplate transactionTemplate;

    @Autowired
    private DeviceRegistryCache registryCache;

    @Autowired
    private DeviceSnapshotCache liveSnapshotCache;

    @Autowired
    @Qualifier("ingestorSnapshotCache")
    private DeviceSnapshotCache ingestorSnapshotCache;

    @Autowired
    private AlertRuleService alertRuleService;

    @Autowired
    private AlertEvaluationService alertEvaluationService;

    @Autowired
    private AlertEventRepository alertEventRepository;

    @Autowired
    private ExternalMqttOutboxRepository externalMqttOutboxRepository;

    @Autowired
    private AlertProperties alertProperties;

    @Autowired
    private ObjectMapper objectMapper;

    @Autowired
    private TelemetryProcessingService telemetryProcessingService;

    private MockMvc mockMvc;
    private InfluxDBClient mockInfluxClient;
    private InfluxDbTelemetryService influxService;
    private PipelineHealthMonitor healthMonitor;
    private Path deadLetterLp;
    private Path unknownItemsDlq;
    private TelemetryIngestor ingestor;

    @BeforeEach
    void setUp() throws IOException {
        mockMvc = MockMvcBuilders.webAppContextSetup(webApplicationContext).build();
        LandingTestSchema.createAndTruncate(jdbcTemplate);
        alertEventRepository.deleteAll();
        externalMqttOutboxRepository.deleteAll();

        Path rulesDir = tempDir.resolve("rules");
        if (Files.exists(rulesDir)) {
            try (Stream<Path> files = Files.list(rulesDir)) {
                for (Path f : files.toList()) {
                    Files.deleteIfExists(f);
                }
            }
        }
        alertRuleService.reloadRules();
        alertEvaluationService.setClock(Clock.systemUTC());
        alertEvaluationService.rehydrateActiveStates();

        registryCache.clear();
        registryCache.register(
                new DeviceKey("DEMO01", "DEMO01"),
                new RegisteredDeviceMeta("DEMO01", "Pump", "Demo Pump 1", 3, PublishMode.CYCLE));

        liveSnapshotCache.clear();
        ingestorSnapshotCache.clear();

        deadLetterLp = tempDir.resolve("telemetry-test.lp");
        unknownItemsDlq = tempDir.resolve("unknown-items-test.jsonl");
        Files.deleteIfExists(deadLetterLp);
        Files.deleteIfExists(unknownItemsDlq);

        mockInfluxClient = mock(InfluxDBClient.class);
        InfluxDbProperties influxProps = new InfluxDbProperties(
                true, "http://127.0.0.1:8181", "test-token", "kepware_telemetry", "device_telemetry",
                null, deadLetterLp.toString());
        influxService = new InfluxDbTelemetryService(influxProps, mockInfluxClient);

        DataLoggerProperties dlProps = new DataLoggerProperties(
                true, 1000L, "device_telemetry_v2", "UTC", unknownItemsDlq.toString(),
                500L, 30_000L, true, 10_000L, 15L, 0L);
        healthMonitor = new PipelineHealthMonitor(dlProps, jdbcTemplate, liveSnapshotCache, ingestorSnapshotCache);
        ingestor = new TelemetryIngestor(
                dlProps,
                DemoProperties.defaults(),
                jdbcTemplate,
                transactionTemplate,
                registryCache,
                ingestorSnapshotCache,
                influxService,
                alertEvaluationService,
                alertProperties,
                objectMapper,
                healthMonitor,
                null);
    }

    @Test
    @SuppressWarnings("unchecked")
    void groupsNarrowRowsByDeviceAndTimestampPreservingTagsBadQualityAndDedup() {
        Instant t1 = Instant.parse("2026-12-15T10:00:00Z");
        Instant t2 = Instant.parse("2026-12-15T10:00:01Z");

        insertLanding("DEMO01.DEMO01.Monitored.seq", 51.0, null, 192, t1);
        insertLanding("DEMO01.DEMO01.Monitored.temperature", 70.0, null, 192, t1);
        // Second copy of the same (item_id, item_ts), e.g. a Store & Forward replay: the first copy wins
        insertLanding("DEMO01.DEMO01.Monitored.temperature", 72.5, null, 192, t1);
        insertLanding("DEMO01.DEMO01.Monitored.pressure", null, "33.5", 192, t1);
        // Bad quality reading at t2: temperature omitted, listed in bad_quality_tags
        insertLanding("DEMO01.DEMO01.Monitored.seq", 52.0, null, 192, t2);
        insertLanding("DEMO01.DEMO01.Monitored.temperature", 99.0, null, 0, t2);

        IngestResult result = ingestor.ingestOnce();
        assertThat(result.claimedRows()).isEqualTo(6);
        assertThat(result.deduplicatedRows()).isEqualTo(1);
        assertThat(result.snapshotsWritten()).isEqualTo(2);
        assertThat(countPendingLanding()).isZero();

        ArgumentCaptor<List<Point>> pointsCaptor = ArgumentCaptor.forClass(List.class);
        verify(mockInfluxClient, times(1)).writePoints(pointsCaptor.capture());
        List<Point> written = pointsCaptor.getValue();
        assertThat(written).hasSize(2);

        String line1 = written.get(0).toLineProtocol(WritePrecision.MS);
        assertThat(line1).startsWith(
                "device_telemetry_v2,channel=DEMO01,device=DEMO01,device_name=Demo\\ Pump\\ 1,device_type=Pump,publish_mode=CYCLE,serial_number=DEMO01 ");
        assertThat(line1).contains("seq=51").contains("temperature=70").contains("pressure=33.5");
        assertThat(line1).doesNotContain("bad_quality_tags");

        String line2 = written.get(1).toLineProtocol(WritePrecision.MS);
        assertThat(line2).contains("seq=52").contains("pressure=33.5")
                .contains("bad_quality_tags=\"temperature\"");
        assertThat(line2).doesNotContain("temperature=");
    }

    @Test
    void crossPathCopyInALaterBatchIsSkippedAndStoredOnce() {
        Instant t1 = Instant.parse("2026-12-15T10:00:00Z");
        long mqttId = insertLandingFrom("MQTT", "DEMO01.DEMO01.Monitored.seq", 51.0, null, 192, t1);
        assertThat(ingestor.ingestOnce().deduplicatedRows()).isZero();

        // DataLogger copy of the same reading lands later (text value, like Kepware writes it)
        long dlId = insertLandingFrom("DATALOGGER", "DEMO01.DEMO01.Monitored.seq", null, "51", 192, t1);
        IngestResult second = ingestor.ingestOnce();

        assertThat(second.claimedRows()).isEqualTo(1);
        assertThat(second.deduplicatedRows()).isEqualTo(1);
        assertThat(second.snapshotsWritten()).isZero();
        assertThat(countPendingLanding()).isZero();
        assertThat(jdbcTemplate.queryForObject(
                "SELECT duplicate FROM telemetry_landing WHERE id = ?", Boolean.class, mqttId)).isFalse();
        assertThat(jdbcTemplate.queryForObject(
                "SELECT duplicate FROM telemetry_landing WHERE id = ?", Boolean.class, dlId)).isTrue();
        assertThat(jdbcTemplate.queryForList("SELECT source FROM reading_key", String.class))
                .containsExactly("MQTT");
    }

    @Test
    void bothCopiesInOneBatchFirstLandedWinsAndOthersStillStore() {
        Instant t1 = Instant.parse("2026-12-15T10:00:00Z");
        Instant t2 = Instant.parse("2026-12-15T10:00:00.500Z");
        insertLandingFrom("DATALOGGER", "DEMO01.DEMO01.Monitored.temperature", null, "33.2627", 192, t1);
        insertLandingFrom("MQTT", "DEMO01.DEMO01.Monitored.temperature", 33.2626991, null, 192, t1);
        // A DataLogger-only sample at another time is a different reading, not a duplicate
        insertLandingFrom("DATALOGGER", "DEMO01.DEMO01.Monitored.temperature", null, "33.2627", 192, t2);

        IngestResult result = ingestor.ingestOnce();

        assertThat(result.deduplicatedRows()).isEqualTo(1);
        assertThat(result.snapshotsWritten()).isEqualTo(2);
        assertThat(jdbcTemplate.queryForObject(
                "SELECT source FROM reading_key WHERE item_ts = ?", String.class,
                LocalDateTime.ofInstant(t1, ZoneOffset.UTC))).isEqualTo("DATALOGGER");
    }

    @Test
    void valuesMatchAcrossPathsDespiteDataLoggerTextPrecision() {
        assertThat(TelemetryIngestor.sameValue(33.2626991, 33.2627)).isTrue();
        assertThat(TelemetryIngestor.sameValue(1082.0, 1082.0)).isTrue();
        assertThat(TelemetryIngestor.sameValue(Boolean.TRUE, 1.0)).isTrue();
        assertThat(TelemetryIngestor.sameValue(70.0, 72.5)).isFalse();
        assertThat(TelemetryIngestor.sameValue("RUN", "run")).isTrue();
        assertThat(TelemetryIngestor.sameValue("RUN", "STOP")).isFalse();
    }

    @Test
    void reorderWindowLeavesFreshRowsForTheNextTick() {
        TelemetryIngestor windowed = new TelemetryIngestor(
                new DataLoggerProperties(true, 1000L, "device_telemetry_v2", "UTC",
                        unknownItemsDlq.toString(), 500L, 30_000L, true, 10_000L, 15L, 2000L),
                DemoProperties.defaults(), jdbcTemplate, transactionTemplate, registryCache,
                ingestorSnapshotCache, influxService, alertEvaluationService, alertProperties,
                objectMapper, healthMonitor, null);
        // Earlier than every other test's readings: alert evaluation remembers the newest time per asset.
        Instant now = Instant.parse("2026-12-01T00:00:00Z");
        windowed.setClock(Clock.fixed(now, ZoneOffset.UTC));
        insertLanding("DEMO01.DEMO01.Monitored.seq", 1.0, null, 192, now.minusSeconds(10)); // landed 10 s ago
        jdbcTemplate.update(
                "INSERT INTO telemetry_landing (item_id, num_value, quality, item_ts, inserted_at) VALUES (?, ?, ?, ?, ?)",
                "DEMO01.DEMO01.Monitored.seq", 2.0, 192, LocalDateTime.ofInstant(now, ZoneOffset.UTC),
                Timestamp.from(now.minusMillis(500))); // landed 0.5 s ago

        assertThat(windowed.ingestOnce().claimedRows()).isEqualTo(1);
        assertThat(countPendingLanding()).isEqualTo(1);

        windowed.setClock(Clock.fixed(now.plusSeconds(2), ZoneOffset.UTC));
        assertThat(windowed.ingestOnce().claimedRows()).isEqualTo(1);
        assertThat(countPendingLanding()).isZero();
    }

    @Test
    void dataLoggerReadingsStoredWhileMqttIsDownAreReportedAsGapFilled(CapturedOutput output) {
        healthMonitor.onMqttDisconnected("MQTT_CONNECTION_LOST");
        Instant t1 = Instant.parse("2026-12-15T10:00:00Z");
        insertLandingFrom("DATALOGGER", "DEMO01.DEMO01.Monitored.seq", null, "51", 192, t1);
        insertLandingFrom("DATALOGGER", "DEMO01.DEMO01.Monitored.seq", null, "52", 192, t1.plusSeconds(1));
        ingestor.ingestOnce();
        assertThat(output.getOut()).doesNotContain("GAP_FILLED");

        healthMonitor.onMqttConnected();
        insertLandingFrom("MQTT", "DEMO01.DEMO01.Monitored.seq", 53.0, null, 192, t1.plusSeconds(2));
        ingestor.ingestOnce();
        assertThat(output.getOut()).contains("GAP_FILLED device=DEMO01.DEMO01")
                .contains("seq=51..52 seq_rows=2 source=DATALOGGER");
    }

    @Test
    void crashAfterInfluxRollsBackAndReclaimsIdempotently() {
        Instant t1 = Instant.parse("2026-12-15T10:01:00Z");
        insertLanding("DEMO01.DEMO01.Monitored.seq", 10.0, null, 192, t1);
        insertLanding("DEMO01.DEMO01.Monitored.temperature", 65.0, null, 192, t1);

        ingestor.setCrashPointOverride("AFTER_INFLUX");
        assertThatThrownBy(() -> ingestor.ingestOnce())
                .isInstanceOf(SimulatedCrashException.class);

        // Influx was written, but Postgres rolled back and snapshot cache stayed untouched
        verify(mockInfluxClient, times(1)).writePoints(any());
        assertThat(countPendingLanding()).isEqualTo(2);
        assertThat(ingestorSnapshotCache.getSnapshot(new DeviceKey("DEMO01", "DEMO01"))).isEmpty();

        // After recovery, same rows are re-claimed and overwritten idempotently in InfluxDB
        ingestor.setCrashPointOverride(null);
        IngestResult recovered = ingestor.ingestOnce();
        assertThat(recovered.claimedRows()).isEqualTo(2);
        assertThat(countPendingLanding()).isZero();
        verify(mockInfluxClient, times(2)).writePoints(any());
        assertThat(ingestorSnapshotCache.getSnapshot(new DeviceKey("DEMO01", "DEMO01")))
                .isPresent()
                .get()
                .satisfies(s -> assertThat(s.tags()).containsEntry("seq", 10.0).containsEntry("temperature", 65.0));
    }

    @Test
    void influxFailureRollsBackWithExponentialBackoffAnd4xxDeadLetters() throws Exception {
        Instant baseNow = Instant.parse("2026-12-15T10:05:00Z");
        ingestor.setClock(Clock.fixed(baseNow, ZoneOffset.UTC));
        insertLanding("DEMO01.DEMO01.Monitored.seq", 1.0, null, 192, baseNow.minusSeconds(1));

        // 1. Retryable 503 -> rollback, backoff 500ms -> 1000ms
        AtomicInteger callCount = new AtomicInteger();
        doAnswer(inv -> {
            if (callCount.incrementAndGet() <= 2) {
                throw new InfluxDBApiHttpException("503", HttpHeaders.of(Map.of(), (a, b) -> true), 503);
            }
            return null;
        }).when(mockInfluxClient).writePoints(any());

        assertThatThrownBy(() -> ingestor.ingestOnce()).isInstanceOf(InfluxDBApiHttpException.class);
        assertThat(countPendingLanding()).isEqualTo(1);
        assertThat(ingestor.getCurrentRetryAttempt()).isEqualTo(1);
        assertThat(ingestor.getNextRetryAfter()).isEqualTo(baseNow.plusMillis(500));

        // Poll during backoff window skips
        ingestor.setClock(Clock.fixed(baseNow.plusMillis(100), ZoneOffset.UTC));
        ingestor.pollAndIngest();
        verify(mockInfluxClient, times(1)).writePoints(any());

        // Past first backoff -> second 503 doubles backoff to 1000ms
        Instant t2 = baseNow.plusMillis(600);
        ingestor.setClock(Clock.fixed(t2, ZoneOffset.UTC));
        ingestor.pollAndIngest();
        assertThat(ingestor.getCurrentRetryAttempt()).isEqualTo(2);
        assertThat(ingestor.getNextRetryAfter()).isEqualTo(t2.plusMillis(1000));
        assertThat(countPendingLanding()).isEqualTo(1);

        // Recovery succeeds and resets backoff
        ingestor.setClock(Clock.fixed(t2.plusMillis(1100), ZoneOffset.UTC));
        ingestor.pollAndIngest();
        assertThat(countPendingLanding()).isZero();
        assertThat(ingestor.getCurrentRetryAttempt()).isZero();

        // 2. Non-retryable 400 -> dead-letter file written and landing row committed
        insertLanding("DEMO01.DEMO01.Monitored.seq", 2.0, null, 192, baseNow.plusSeconds(5));
        doThrow(new InfluxDBApiHttpException("400", HttpHeaders.of(Map.of(), (a, b) -> true), 400))
                .when(mockInfluxClient).writePoints(any());
        ingestor.ingestOnce();
        assertThat(countPendingLanding()).isZero();
        assertThat(Files.readString(deadLetterLp)).contains("device_telemetry_v2,channel=DEMO01,device=DEMO01");

        // 3. Unwritable dead-letter path on 400 -> rolls back instead of committing
        Path dirAsFile = Files.createDirectory(tempDir.resolve("blocked-lp-dir"));
        InfluxDbTelemetryService unwritableInflux = new InfluxDbTelemetryService(
                new InfluxDbProperties(true, "http://127.0.0.1:8181", "t", "db", "device_telemetry",
                        null, dirAsFile.toString()),
                mockInfluxClient);
        TelemetryIngestor failingDlqIngestor = new TelemetryIngestor(
                new DataLoggerProperties(true, 1000L, "device_telemetry_v2", "UTC",
                        unknownItemsDlq.toString(), 500L, 30_000L, true, 10_000L, 15L, 0L),
                DemoProperties.defaults(), jdbcTemplate, transactionTemplate, registryCache,
                ingestorSnapshotCache, unwritableInflux, alertEvaluationService, alertProperties,
                objectMapper, healthMonitor, null);
        insertLanding("DEMO01.DEMO01.Monitored.seq", 3.0, null, 192, baseNow.plusSeconds(6));
        assertThatThrownBy(failingDlqIngestor::ingestOnce).isInstanceOf(UncheckedIOException.class);
        assertThat(countPendingLanding()).isEqualTo(1);
    }

    @Test
    void alertRollbackRehydratesInMemoryStateAndRetriesCleanly() {
        createOverheatRule();
        Instant t1 = Instant.parse("2026-12-15T10:10:00Z");
        insertLanding("DEMO01.DEMO01.Monitored.temperature", 92.0, null, 192, t1);

        ingestor.setCrashPointOverride("BEFORE_COMMIT");
        assertThatThrownBy(() -> ingestor.ingestOnce())
                .isInstanceOf(SimulatedCrashException.class);

        // Both alert_events and telemetry_landing rolled back, and in-memory state was rehydrated to 0 firing
        assertThat(alertEventRepository.findAll()).isEmpty();
        assertThat(countPendingLanding()).isEqualTo(1);
        assertThat(alertEvaluationService.getActiveFiringCount()).isZero();

        // Retry without crash point commits alert once
        ingestor.setCrashPointOverride(null);
        ingestor.ingestOnce();
        assertThat(countPendingLanding()).isZero();
        List<AlertEventEntity> saved = alertEventRepository.findAll();
        assertThat(saved).singleElement().satisfies(a -> {
            assertThat(a.getStatus()).isEqualTo(AlertStatus.OPEN);
            assertThat(a.getTriggeredAt()).isEqualTo(t1);
        });
    }

    @Test
    void lateAlertEpisodeOpensAndClosesWithReadingTimestampsAndExposesLateFlag() throws Exception {
        createOverheatRule();

        Instant tNow = Instant.parse("2026-12-15T10:20:00Z");
        ingestor.setClock(Clock.fixed(tNow, ZoneOffset.UTC));
        alertEvaluationService.setClock(Clock.fixed(tNow, ZoneOffset.UTC));

        Instant tOpen = tNow.minusSeconds(180);
        Instant tClose = tNow.minusSeconds(120);
        insertLanding("DEMO01.DEMO01.Monitored.temperature", 90.0, null, 192, tOpen);
        insertLanding("DEMO01.DEMO01.Monitored.temperature", 50.0, null, 192, tClose);

        ingestor.ingestOnce();
        List<AlertEventEntity> events = alertEventRepository.findAll();
        assertThat(events).singleElement().satisfies(a -> {
            assertThat(a.getStatus()).isEqualTo(AlertStatus.RESOLVED);
            assertThat(a.getLate()).isTrue();
            assertThat(a.getTriggeredAt()).isEqualTo(tOpen);
            assertThat(a.getResolvedAt()).isEqualTo(tClose);
        });

        Long lateId = events.getFirst().getId();
        mockMvc.perform(get("/api/alerts/{id}", lateId))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.late").value(true))
                .andExpect(jsonPath("$.status").value("RESOLVED"));

        // Fresh breach (5s lag <= 60s threshold) -> late=false
        Instant tFresh = tNow.minusSeconds(5);
        insertLanding("DEMO01.DEMO01.Monitored.temperature", 95.0, null, 192, tFresh);
        ingestor.ingestOnce();

        List<AlertEventEntity> allAfterFresh = alertEventRepository.findAll();
        assertThat(allAfterFresh).hasSize(2);
        AlertEventEntity freshAlert = allAfterFresh.stream()
                .filter(a -> !a.getId().equals(lateId))
                .findFirst()
                .orElseThrow();
        assertThat(freshAlert.getLate()).isFalse();
        mockMvc.perform(get("/api/alerts/{id}", freshAlert.getId()))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.late").value(false));

        // Verify ExternalMqttBridgeService includes "late":true in outbound payload
        ExternalMqttProperties extProps = new ExternalMqttProperties(
                true, "tcp://127.0.0.1:1884", "ext-late-test", "", "", 1,
                "kepware/external/alerts", "kepware/external/command-acks", "kepware/external/commands",
                tempDir.resolve("ext-late.jsonl").toString(), 5000, 1000);
        ExternalMqttBridgeService extBridge = new ExternalMqttBridgeService(
                extProps, externalMqttOutboxRepository, objectMapper, null);
        AlertRule rule = new AlertRule(
                1L, "Overheat", null, "DEMO01", "DEMO01", RuleType.MVEL, AlertSeverity.CRITICAL,
                null, "temperature > 80.0", Set.of("temperature"), null, 0, true, true,
                Instant.EPOCH, Instant.EPOCH, "rules.csv");
        extBridge.publishAlertEvent("ALERT_OPEN", rule, "CYCLE", "Hot", tOpen, true);
        List<ExternalMqttOutboxEntity> outbox = externalMqttOutboxRepository.findAll();
        assertThat(outbox).singleElement().satisfies(o ->
                assertThat(o.getPayloadJson()).contains("\"late\":true"));
    }

    @Test
    @SuppressWarnings("unchecked")
    void staleReplayWritesToInfluxWithoutRaisingAlert() {
        createOverheatRule();
        Instant tNewer = Instant.parse("2026-12-15T10:30:00Z");
        Instant tStale = Instant.parse("2026-12-15T10:25:00Z");

        insertLanding("DEMO01.DEMO01.Monitored.temperature", 50.0, null, 192, tNewer);
        ingestor.ingestOnce();

        insertLanding("DEMO01.DEMO01.Monitored.temperature", 95.0, null, 192, tStale);
        IngestResult staleResult = ingestor.ingestOnce();

        assertThat(staleResult.staleReplays()).isEqualTo(1);
        assertThat(countPendingLanding()).isZero();
        assertThat(alertEventRepository.findAll()).isEmpty();
        assertThat(ingestorSnapshotCache.getSnapshot(new DeviceKey("DEMO01", "DEMO01")))
                .isPresent()
                .get()
                .satisfies(s -> assertThat(s.tags()).containsEntry("temperature", 50.0));

        ArgumentCaptor<List<Point>> captor = ArgumentCaptor.forClass(List.class);
        verify(mockInfluxClient, times(2)).writePoints(captor.capture());
        String staleLine = captor.getAllValues().get(1).getFirst().toLineProtocol(WritePrecision.MS);
        assertThat(staleLine).contains("temperature=95");
    }

    @Test
    void unknownItemWritesDeadLetterAndRollsBackIfUnwritable() throws Exception {
        Instant t1 = Instant.parse("2026-12-15T10:40:00Z");
        insertLanding("UNKNOWN99.UNKNOWN99.Monitored.temp", 42.0, null, 192, t1);

        IngestResult res = ingestor.ingestOnce();
        assertThat(res.unknownRows()).isEqualTo(1);
        assertThat(res.snapshotsWritten()).isZero();
        assertThat(countPendingLanding()).isZero();
        verify(mockInfluxClient, never()).writePoints(any());
        assertThat(Files.readString(unknownItemsDlq))
                .contains("UNKNOWN99.UNKNOWN99.Monitored.temp")
                .contains("UNREGISTERED_DEVICE");

        // Unwritable unknown-item dead-letter file -> rolls back transaction
        Path blockedDir = Files.createDirectory(tempDir.resolve("blocked-unknown-dir"));
        TelemetryIngestor blockedIngestor = new TelemetryIngestor(
                new DataLoggerProperties(true, 1000L, "device_telemetry_v2", "UTC",
                        blockedDir.toString(), 500L, 30_000L, true, 10_000L, 15L, 0L),
                DemoProperties.defaults(), jdbcTemplate, transactionTemplate, registryCache,
                ingestorSnapshotCache, influxService, alertEvaluationService, alertProperties,
                objectMapper, healthMonitor, null);
        insertLanding("UNKNOWN99.UNKNOWN99.Monitored.temp", 43.0, null, 192, t1.plusSeconds(1));
        assertThatThrownBy(blockedIngestor::ingestOnce).isInstanceOf(UncheckedIOException.class);
        assertThat(countPendingLanding()).isEqualTo(1);
    }

    @Test
    void liveAndIngestorCachesAreStrictlyIsolated() throws Exception {
        Instant t1 = Instant.parse("2026-12-15T10:50:00Z");
        insertLanding("DEMO01.DEMO01.Monitored.seq", 77.0, null, 192, t1);
        ingestor.ingestOnce();

        // Live snapshot API must NOT contain ingestor data
        mockMvc.perform(get("/api/telemetry/snapshots"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.length()").value(0));

        // Updating live cache via MQTT must not alter ingestorSnapshotCache
        long liveTs = t1.plusSeconds(10).toEpochMilli();
        String mqttJson = """
                {
                  "timestamp": %d,
                  "values": [
                    {"id": "DEMO01.DEMO01.Monitored.seq", "v": 88, "q": true, "t": %d}
                  ]
                }
                """.formatted(liveTs, liveTs);
        telemetryProcessingService.processMessage("kepware/cycle", PublishMode.CYCLE, mqttJson);

        assertThat(liveSnapshotCache.getSnapshot(new DeviceKey("DEMO01", "DEMO01")))
                .isPresent()
                .get()
                .satisfies(s -> assertThat(s.tags()).containsEntry("seq", 88.0));
        assertThat(ingestorSnapshotCache.getSnapshot(new DeviceKey("DEMO01", "DEMO01")))
                .isPresent()
                .get()
                .satisfies(s -> assertThat(s.tags()).containsEntry("seq", 77.0));
    }

    private void createOverheatRule() {
        alertRuleService.createRule(new AlertRuleRequest(
                "Overheat",
                "High temp",
                "DEMO01",
                "DEMO01",
                RuleType.STRUCTURED,
                AlertSeverity.CRITICAL,
                new ConditionGroup(
                        LogicalOperator.AND,
                        List.of(SignalCondition.of("temperature", ConditionOperator.GT, 80.0)),
                        List.of()),
                null,
                "Overheat ${asset}: ${temperature}",
                0,
                true,
                true,
                null));
    }

    private void insertLanding(
            String itemId, Double numValue, String strValue, Integer quality, Instant itemTs) {
        jdbcTemplate.update(
                "INSERT INTO telemetry_landing (item_id, num_value, str_value, quality, item_ts, inserted_at) "
                        + "VALUES (?, ?, ?, ?, ?, ?)",
                itemId, numValue, strValue, quality,
                LocalDateTime.ofInstant(itemTs, ZoneOffset.UTC),
                Timestamp.from(itemTs));
    }

    private long insertLandingFrom(
            String source, String itemId, Double numValue, String strValue, Integer quality, Instant itemTs) {
        jdbcTemplate.update(
                "INSERT INTO telemetry_landing (item_id, num_value, str_value, quality, item_ts, inserted_at, source) "
                        + "VALUES (?, ?, ?, ?, ?, ?, ?)",
                itemId, numValue, strValue, quality,
                LocalDateTime.ofInstant(itemTs, ZoneOffset.UTC),
                Timestamp.from(itemTs), source);
        return jdbcTemplate.queryForObject("SELECT MAX(id) FROM telemetry_landing", Long.class);
    }

    private long countPendingLanding() {
        Long count = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM telemetry_landing WHERE ingested_at IS NULL", Long.class);
        return count != null ? count : 0L;
    }
}
