package com.fpt.kepware.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.net.http.HttpHeaders;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fpt.kepware.config.AlertProperties;
import com.fpt.kepware.config.InfluxDbProperties;
import com.fpt.kepware.config.TelemetryProperties;
import com.fpt.kepware.dto.PublishMode;
import com.fpt.kepware.dto.alert.AlertRule;
import com.fpt.kepware.dto.alert.AlertSeverity;
import com.fpt.kepware.dto.alert.AlertStatus;
import com.fpt.kepware.dto.alert.RuleType;
import com.fpt.kepware.entity.AlertEventEntity;
import com.fpt.kepware.entity.OnboardedDeviceEntity;
import com.fpt.kepware.repository.AlertEventRepository;
import com.fpt.kepware.repository.OnboardedDeviceRepository;
import com.fpt.kepware.service.KepwarePayloadParser.DeviceKey;
import com.fpt.kepware.service.KepwarePayloadParser.ParsedPayload;
import com.fpt.kepware.service.KepwarePayloadParser.TagReading;
import com.fpt.kepware.service.alert.AlertDiskSpool;
import com.fpt.kepware.service.alert.AlertEvaluationService;
import com.fpt.kepware.service.alert.AlertRuleService;
import com.fpt.kepware.service.alert.AlertStorageDispatcher;
import com.fpt.kepware.service.alert.InfluxDbAlertStorageService;
import com.fpt.kepware.service.alert.InfluxDbAlertStorageService.AlertPointPayload;
import com.fpt.kepware.service.alert.MvelRuleEngine;
import com.influxdb.v3.client.InfluxDBApiHttpException;
import com.influxdb.v3.client.InfluxDBClient;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.dao.DataIntegrityViolationException;

class DurabilityHardeningTest {

    @TempDir
    Path tmp;

    private final ObjectMapper mapper = new ObjectMapper().findAndRegisterModules();

    @Test
    void parserSupportsThingWorxAndKepwareFormatsWithBackwardCompatibility() {
        KepwarePayloadParser parser = new KepwarePayloadParser(mapper);

        // 1. ThingWorx 'properties' object with ISO-8601 timestamp + replay flag
        String twxProperties = """
                {
                  "thingName": "SN-PUMP-01.Cooling_Pump",
                  "timestamp": "2026-12-10T06:00:00Z",
                  "replay": true,
                  "properties": {
                    "temperature": {"value": 72.5, "quality": "GOOD", "timestamp": "2026-12-10T06:00:00Z"},
                    "pressure": 41
                  }
                }
                """;
        ParsedPayload parsedProps = parser.parse(twxProperties);
        DeviceKey key = new DeviceKey("SN-PUMP-01", "Cooling_Pump");
        assertThat(parsedProps.replayed()).isTrue();
        assertThat(parsedProps.batchTimestampMs()).isEqualTo(Instant.parse("2026-12-10T06:00:00Z").toEpochMilli());
        assertThat(parsedProps.readingsByDevice().get(key))
                .extracting(TagReading::tagName, TagReading::value)
                .containsExactly(
                        org.assertj.core.groups.Tuple.tuple("temperature", 72.5),
                        org.assertj.core.groups.Tuple.tuple("pressure", 41.0));

        // 2. ThingWorx 'tags' object with channel+device fields
        String twxTags = """
                {
                  "channel": "SN-CNC-02",
                  "device": "Mill_A",
                  "timestamp": 1700000005000,
                  "tags": {
                    "vibration": {"v": 3.4, "q": false, "t": 1700000005000}
                  }
                }
                """;
        ParsedPayload parsedTags = parser.parse(twxTags);
        TagReading badVib = parsedTags.readingsByDevice().get(new DeviceKey("SN-CNC-02", "Mill_A")).getFirst();
        assertThat(badVib.tagName()).isEqualTo("vibration");
        assertThat(badVib.goodQuality()).isFalse();

        // 3. Backward-compatible Kepware narrow JSON
        String kepwareNarrow = """
                {
                  "timestamp": 1700000000000,
                  "values": [
                    {"id": "DemoChannel.Device1.Monitored.temp", "v": 55, "q": true, "t": 1700000000000}
                  ]
                }
                """;
        ParsedPayload parsedKepware = parser.parse(kepwareNarrow);
        assertThat(parsedKepware.replayed()).isFalse();
        assertThat(parsedKepware.readingsByDevice().get(new DeviceKey("DemoChannel", "Device1")).getFirst().value())
                .isEqualTo(55.0);
    }

    @Test
    void snapshotCacheEnforcesNewestWinsAndStartupHydrationPreventsColdStartSkip() {
        DeviceSnapshotCache cache = new DeviceSnapshotCache();
        DeviceKey key = new DeviceKey("SN-01", "Pump_A");

        // Startup hydration loads 2 tags at t=1000
        InfluxDbTelemetryService influx = mock(InfluxDbTelemetryService.class);
        when(influx.isEnabled()).thenReturn(true);
        when(influx.getClient()).thenReturn(mock(InfluxDBClient.class));
        when(influx.queryRecent("SN-01", "Pump_A", null, "-24h", null, null, 1)).thenReturn(List.of(Map.of(
                "time", "2026-12-10T06:00:00Z",
                "channel", "SN-01",
                "device", "Pump_A",
                "publish_mode", "CYCLE",
                "temperature", 50.0,
                "pressure", 20.0
        )));

        OnboardedDeviceEntity entity = new OnboardedDeviceEntity();
        entity.setKepwareChannel("SN-01");
        entity.setKepwareDevice("Pump_A");
        OnboardedDeviceRepository repo = mock(OnboardedDeviceRepository.class);
        when(repo.findAll()).thenReturn(List.of(entity));

        // Live newer reading arrives at t=2026-12-10T06:01:00Z before hydration runs
        long newerTs = Instant.parse("2026-12-10T06:01:00Z").toEpochMilli();
        cache.mergeAndGetTransition(key, List.of(new TagReading("temperature", 75.0, true, newerTs)), newerTs);

        DeviceSnapshotHydrator hydrator = new DeviceSnapshotHydrator(influx, repo, cache);
        hydrator.hydrateOnStartup();

        // Hydration must fill missing 'pressure' (20.0) WITHOUT overwriting newer 'temperature' (75.0)
        DeviceSnapshotCache.Snapshot snap = cache.getSnapshot(key).orElseThrow();
        assertThat(snap.tags()).containsEntry("temperature", 75.0).containsEntry("pressure", 20.0);

        // Stale replay at t=2026-12-10T05:59:00Z must NOT overwrite live temperature (75.0)
        long olderTs = Instant.parse("2026-12-10T05:59:00Z").toEpochMilli();
        DeviceSnapshotCache.MergeResult stale = cache.mergeAndGetTransition(
                key, List.of(new TagReading("temperature", 10.0, true, olderTs)), olderTs);
        assertThat(stale.staleReplay()).isTrue();
        assertThat(stale.currentTags()).containsEntry("temperature", 75.0);
    }

    @Test
    void alertEvaluationSkipsOutOfOrderHistoricalReadingsToPreventFlapping() {
        AlertProperties props = AlertProperties.defaults();
        AlertRuleService ruleService = mock(AlertRuleService.class);
        MvelRuleEngine ruleEngine = new MvelRuleEngine();
        AlertStorageDispatcher dispatcher = mock(AlertStorageDispatcher.class);
        AlertEventRepository repo = mock(AlertEventRepository.class);

        AlertRule rule = new AlertRule(
                1L, "HighTemp", null, "Ch", "Dev", RuleType.MVEL, AlertSeverity.CRITICAL,
                null, "temperature > 80.0", Set.of("temperature"), null, 0, true, true,
                Instant.EPOCH, Instant.EPOCH, "rules.csv");
        when(ruleService.getEnabledRulesForAsset("Ch", "Dev")).thenReturn(List.of(rule));

        AlertEvaluationService eval = new AlertEvaluationService(props, ruleService, ruleEngine, dispatcher, repo);
        DeviceKey key = new DeviceKey("Ch", "Dev");

        // Newer normal reading at t=200s evaluated first
        eval.evaluate(key, PublishMode.CYCLE, Map.of("temperature", 40.0), Map.of(), 200_000L);
        // Out-of-order historical breach at t=100s arrives later -> skipped, no flapping!
        eval.evaluate(key, PublishMode.CYCLE, Map.of("temperature", 95.0), Map.of(), 100_000L);

        assertThat(eval.getAlertsTriggered()).isZero();
        assertThat(eval.getSkippedStaleEvaluations()).isEqualTo(1);
    }

    @Test
    void rawDeadLetterSavesMalformedPayloadAndRefusesAckWhenDiskWriteFails() throws Exception {
        KepwarePayloadParser parser = new KepwarePayloadParser(mapper);
        MqttLandingInbox inbox = new MqttLandingInbox(com.fpt.kepware.config.DataLoggerProperties.defaults()) {
            @Override
            protected void insertRows(List<LandingRow> rows) {
                throw new AssertionError("unparseable payload must not reach the landing table");
            }
        };

        // 1. Valid path: malformed JSON is saved to raw-mqtt.log and ack runs
        Path rawLog = tmp.resolve("raw-mqtt.log");
        TelemetryProcessingService svc = new TelemetryProcessingService(
                parser, new DeviceSnapshotCache(), inbox, new TelemetryProperties(2, true, rawLog.toString()));

        AtomicBoolean acked = new AtomicBoolean(false);
        svc.processMessage("kepware/cycle", PublishMode.CYCLE, "{not-valid-json", () -> acked.set(true));
        assertThat(acked).isTrue();
        assertThat(svc.getRawDeadLettered()).isEqualTo(1);
        assertThat(Files.readString(rawLog)).contains("{not-valid-json");

        // 2. Unwritable path (existing directory): throws and NEVER acks
        Path dirAsFile = Files.createDirectory(tmp.resolve("blocked-dir"));
        TelemetryProcessingService failingSvc = new TelemetryProcessingService(
                parser, new DeviceSnapshotCache(), inbox, new TelemetryProperties(2, true, dirAsFile.toString()));
        AtomicBoolean badAcked = new AtomicBoolean(false);

        assertThatThrownBy(() -> failingSvc.processMessage(
                "kepware/cycle", PublishMode.CYCLE, "{bad", () -> badAcked.set(true)))
                .isInstanceOf(RuntimeException.class);
        assertThat(badAcked).isFalse();
    }

    @Test
    void alertDispatcherSpoolsOnPostgresOutageAndDrainsIdempotentlyOnRecovery() {
        Path spoolFile = tmp.resolve("alerts-outbox.jsonl");
        AlertDiskSpool spool = new AlertDiskSpool(spoolFile, mapper);
        AlertProperties props = new AlertProperties(true, false,
                new AlertProperties.Storage(true, false, "asset_alerts", spoolFile.toString(),
                        tmp.resolve("alerts.lp").toString()));
        AlertEventRepository repo = mock(AlertEventRepository.class);
        InfluxDbAlertStorageService influxAlerts = mock(InfluxDbAlertStorageService.class);
        AlertStorageDispatcher dispatcher = new AlertStorageDispatcher(props, repo, influxAlerts, mapper, spool, null);

        AlertRule rule = new AlertRule(
                9L, "Overheat", null, "Ch", "Dev", RuleType.MVEL, AlertSeverity.CRITICAL,
                null, "temp > 80", Set.of("temp"), null, 0, true, true,
                Instant.EPOCH, Instant.EPOCH, "rules.csv");

        // Simulate Postgres down during trigger and resolve
        when(repo.save(any())).thenThrow(new RuntimeException("Postgres down"));
        when(repo.findByRuleIdAndChannelNameAndAssetNameAndStatusInOrderByTriggeredAtDesc(any(), any(), any(), any()))
                .thenThrow(new RuntimeException("Postgres down"));

        Instant t1 = Instant.parse("2026-12-10T06:00:00Z");
        Instant t2 = Instant.parse("2026-12-10T06:01:00Z");
        dispatcher.recordTriggeredAlert(rule, "CYCLE", "High temp", Map.of("temp", 90.0), t1);
        dispatcher.recordResolvedAlert(rule, "CYCLE", Map.of("temp", 45.0), t2);

        assertThat(spool.pendingCount()).isEqualTo(2);
        assertThat(dispatcher.getOutboxPendingCount()).isEqualTo(2);

        // Postgres recovers: trigger hits duplicate key (already applied), resolve saves cleanly
        AlertEventEntity openAlert = new AlertEventEntity();
        openAlert.setId(500L);
        openAlert.setStatus(AlertStatus.OPEN);
        org.mockito.Mockito.reset(repo);
        when(repo.save(any())).thenThrow(new DataIntegrityViolationException("duplicate"));
        when(repo.findByRuleIdAndChannelNameAndAssetNameAndStatusInOrderByTriggeredAtDesc(
                9L, "Ch", "Dev", List.of(AlertStatus.OPEN, AlertStatus.ACKNOWLEDGED)))
                .thenReturn(List.of(openAlert));

        int drained = dispatcher.drainPendingAlerts();
        assertThat(drained).isEqualTo(2);
        assertThat(spool.pendingCount()).isZero();
        assertThat(openAlert.getStatus()).isEqualTo(AlertStatus.RESOLVED);
        verify(repo).saveAll(List.of(openAlert));
    }

    @Test
    void influxAlertStorageRetriesOutageAndDeadLettersRejectedPoints() throws Exception {
        InfluxDBClient client = mock(InfluxDBClient.class);
        InfluxDbTelemetryService telemetry = mock(InfluxDbTelemetryService.class);
        when(telemetry.isEnabled()).thenReturn(true);
        when(telemetry.getClient()).thenReturn(client);

        Path alertsLp = tmp.resolve("alerts.lp");
        AlertProperties props = new AlertProperties(true, false,
                new AlertProperties.Storage(false, true, "asset_alerts",
                        tmp.resolve("alerts-outbox.jsonl").toString(), alertsLp.toString()));

        AtomicInteger calls = new AtomicInteger();
        doAnswer(inv -> {
            int c = calls.incrementAndGet();
            if (c == 1) {
                throw new InfluxDBApiHttpException("503", HttpHeaders.of(Map.of(), (a, b) -> true), 503);
            }
            if (c == 3) {
                throw new InfluxDBApiHttpException("400", HttpHeaders.of(Map.of(), (a, b) -> true), 400);
            }
            return null;
        }).when(client).writePoints(any());

        InfluxDbAlertStorageService alertStorage = new InfluxDbAlertStorageService(telemetry, props, 10, 50, 20);
        try {
            alertStorage.writeAlert(new AlertPointPayload(
                    1L, "Rule1", "Ch", "Dev", "CYCLE", AlertSeverity.CRITICAL, AlertStatus.OPEN,
                    "msg1", "temp > 80", "{}", Instant.parse("2026-12-10T06:00:00Z")));

            long deadline = System.currentTimeMillis() + 3000;
            while (alertStorage.getAlertWrites() < 1 && System.currentTimeMillis() < deadline) {
                Thread.sleep(20);
            }
            assertThat(alertStorage.getAlertWrites()).isEqualTo(1);
            assertThat(alertStorage.getFailedWrites()).isEqualTo(1);

            // Second alert triggers 400 -> goes to alerts.lp instead of retrying forever
            alertStorage.writeAlert(new AlertPointPayload(
                    2L, "Rule2", "Ch", "Dev", "CYCLE", AlertSeverity.WARNING, AlertStatus.OPEN,
                    "msg2", "temp > 90", "{}", Instant.parse("2026-12-10T06:00:05Z")));

            deadline = System.currentTimeMillis() + 3000;
            while (alertStorage.getDeadLetteredWrites() < 1 && System.currentTimeMillis() < deadline) {
                Thread.sleep(20);
            }
            assertThat(alertStorage.getDeadLetteredWrites()).isEqualTo(1);
            assertThat(Files.readString(alertsLp)).contains("asset_alerts,channel=Ch,device=Dev");
        } finally {
            alertStorage.close();
        }
    }

    @Test
    void deadLetterServiceInspectsAndReplaysValidLinesWhileKeepingFailedLines() throws Exception {
        Path telemetryLp = tmp.resolve("telemetry.lp");
        Path alertsLp = tmp.resolve("alerts.lp");
        Path rawLog = tmp.resolve("raw-mqtt.log");
        Path spoolPath = tmp.resolve("alerts-outbox.jsonl");

        Files.write(telemetryLp, List.of(
                "device_telemetry,channel=Ch,device=D1,publish_mode=CYCLE temp=10.0 1700000000000000000",
                "device_telemetry,channel=Ch,device=D2,publish_mode=CYCLE temp=\"bad\" 1700000001000000000"));
        Files.writeString(rawLog, "{\"rawPayload\":\"bad\"}\n");

        InfluxDBClient client = mock(InfluxDBClient.class);
        doThrow(new RuntimeException("type conflict")).when(client).writeRecord(org.mockito.ArgumentMatchers.contains("bad"));

        InfluxDbTelemetryService telemetry = mock(InfluxDbTelemetryService.class);
        when(telemetry.getClient()).thenReturn(client);
        AlertStorageDispatcher dispatcher = mock(AlertStorageDispatcher.class);
        when(dispatcher.getOutboxPendingCount()).thenReturn(0L);

        InfluxDbProperties influxProps = new InfluxDbProperties(
                true, "http://127.0.0.1:8181", "t", "db", "device_telemetry", null, telemetryLp.toString());
        TelemetryProperties telProps = new TelemetryProperties(10, true, rawLog.toString());
        AlertProperties alertProps = new AlertProperties(true, false,
                new AlertProperties.Storage(true, true, "asset_alerts", spoolPath.toString(), alertsLp.toString()));

        DeadLetterService dlq = new DeadLetterService(influxProps, telProps, alertProps, telemetry, dispatcher);

        Map<String, Object> status = dlq.inspectStatus(10);
        assertThat(((Map<?, ?>) status.get("telemetryLp")).get("lineCount")).isEqualTo(2);
        assertThat(((Map<?, ?>) status.get("rawMqttLog")).get("lineCount")).isEqualTo(1);

        Map<String, Object> replay = dlq.replayTelemetryLp();
        assertThat(replay.get("replayed")).isEqualTo(1);
        assertThat(replay.get("failed")).isEqualTo(1);
        assertThat(replay.get("remaining")).isEqualTo(1);
        assertThat(Files.readAllLines(telemetryLp)).singleElement().asString().contains("temp=\"bad\"");
        verify(client, times(2)).writeRecord(anyString());
    }
}
