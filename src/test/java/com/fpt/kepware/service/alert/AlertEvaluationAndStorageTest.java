package com.fpt.kepware.service.alert;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import java.util.stream.Stream;

import com.fpt.kepware.config.AlertProperties;
import com.fpt.kepware.config.InfluxDbProperties;
import com.fpt.kepware.dto.PublishMode;
import com.fpt.kepware.dto.alert.AlertRuleRequest;
import com.fpt.kepware.dto.alert.AlertRuleResponse;
import com.fpt.kepware.dto.alert.AlertSeverity;
import com.fpt.kepware.dto.alert.AlertStatus;
import com.fpt.kepware.dto.alert.ConditionGroup;
import com.fpt.kepware.dto.alert.ConditionOperator;
import com.fpt.kepware.dto.alert.LogicalOperator;
import com.fpt.kepware.dto.alert.RuleType;
import com.fpt.kepware.dto.alert.SignalCondition;
import com.fpt.kepware.entity.AlertEventEntity;
import com.fpt.kepware.repository.AlertEventRepository;
import com.fpt.kepware.service.InfluxDbTelemetryService;
import com.fpt.kepware.service.DeviceSnapshotCache;
import com.fpt.kepware.service.KepwarePayloadParser.DeviceKey;
import com.fpt.kepware.service.LandingTestSchema;
import com.fpt.kepware.service.TelemetryIngestor;
import com.fpt.kepware.service.TelemetryProcessingService;
import com.fpt.kepware.service.onboarding.DeviceRegistryCache;
import com.fpt.kepware.service.onboarding.DeviceRegistryCache.RegisteredDeviceMeta;
import com.fpt.kepware.service.alert.InfluxDbAlertStorageService.AlertPointPayload;
import com.influxdb.v3.client.Point;
import com.influxdb.v3.client.write.WritePrecision;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

@SpringBootTest(properties = {
        "mqtt.enabled=false",
        "influxdb.enabled=false",
        "opcua.enabled=false",
        "telemetry.expected-tags-per-device=2",
        "telemetry.require-complete-snapshot=true",
        "alerts.rules.auto-reload-enabled=false"
})
class AlertEvaluationAndStorageTest {

    @TempDir
    static Path rulesTempDir;

    @DynamicPropertySource
    static void overrideRulesDir(DynamicPropertyRegistry registry) {
        registry.add("alerts.rules.directory", () -> rulesTempDir.toString());
    }

    @Autowired
    private AlertRuleService alertRuleService;

    @Autowired
    private AlertEvaluationService alertEvaluationService;

    @Autowired
    private TelemetryProcessingService telemetryProcessingService;

    @Autowired
    private AlertEventRepository alertEventRepository;

    @Autowired
    private TelemetryIngestor telemetryIngestor;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @Autowired
    private DeviceRegistryCache registryCache;

    @Autowired
    @Qualifier("ingestorSnapshotCache")
    private DeviceSnapshotCache ingestorSnapshotCache;

    @BeforeEach
    void cleanDatabaseAndState() throws IOException {
        alertEventRepository.deleteAll();
        try (Stream<Path> files = Files.list(rulesTempDir)) {
            for (Path file : files.toList()) {
                Files.deleteIfExists(file);
            }
        }
        alertRuleService.reloadRules();
        telemetryProcessingService.clearSnapshots();
        LandingTestSchema.createAndTruncate(jdbcTemplate);
        ingestorSnapshotCache.clear();
        registryCache.clear();
        registryCache.register(new DeviceKey("DemoChannel", "Device1"),
                new RegisteredDeviceMeta("SN-DEMO", "Pump", "Device1", 2, PublishMode.CYCLE));
    }

    /** MQTT inbox lands the rows, then the ingestor (the only alert evaluator) processes them. */
    private void mqttThenIngest(String topic, PublishMode mode, String payload) {
        telemetryProcessingService.processMessage(topic, mode, payload);
        telemetryIngestor.ingestOnce();
    }

    @Test
    void triggersDeduplicatesReFiresAfterCooldownAndAutoResolvesFromMqttThroughIngestor() {
        AlertRuleResponse rule = alertRuleService.createRule(new AlertRuleRequest(
                "OverheatAndHighPressure",
                "Multi-condition rule",
                "DemoChannel",
                "Device1",
                RuleType.STRUCTURED,
                AlertSeverity.CRITICAL,
                new ConditionGroup(
                        LogicalOperator.AND,
                        List.of(
                                SignalCondition.of("Tag01_Temperature", ConditionOperator.GT, 80.0),
                                SignalCondition.of("Tag02_Pressure", ConditionOperator.GTE, 50.0)
                        ),
                        List.of()
                ),
                null,
                "Overheat on ${asset}: T=${Tag01_Temperature}, P=${Tag02_Pressure}",
                60,
                true,
                true,
                null
        ));
        assertThat(Files.exists(rulesTempDir.resolve("alert-rules.csv"))).isTrue();

        // Tick 1 (t=1000s): Normal values -> no alert
        mqttThenIngest("kepware/cycle", PublishMode.CYCLE,
                payload(1_700_000_000_000L, 45.0, 30.0));
        assertThat(alertEventRepository.findAll()).isEmpty();

        // Tick 2 (t=1005s): Breach -> triggers 1 OPEN alert in PostgreSQL
        mqttThenIngest("kepware/onchange", PublishMode.ON_CHANGE,
                payload(1_700_000_005_000L, 88.5, 55.0));
        List<AlertEventEntity> afterFirstBreach = alertEventRepository.findAll();
        assertThat(afterFirstBreach).hasSize(1);
        assertThat(afterFirstBreach.getFirst().getRuleId()).isEqualTo(rule.id());
        assertThat(afterFirstBreach.getFirst().getStatus()).isEqualTo(AlertStatus.OPEN);
        assertThat(afterFirstBreach.getFirst().getMessage()).isEqualTo("Overheat on Device1: T=88.5, P=55.0");
        assertThat(alertEvaluationService.getActiveFiringCount()).isEqualTo(1);

        // Tick 3 (t=1020s, only 15s later < 60s cooldown): Still breaching -> deduplicated (no spam!)
        mqttThenIngest("kepware/cycle", PublishMode.CYCLE,
                payload(1_700_000_020_000L, 91.0, 60.0));
        assertThat(alertEventRepository.findAll()).hasSize(1);

        // Tick 4 (t=1070s, 65s later >= 60s cooldown): Still breaching -> cooldown re-fires 2nd alert
        mqttThenIngest("kepware/cycle", PublishMode.CYCLE,
                payload(1_700_000_070_000L, 93.0, 62.0));
        assertThat(alertEventRepository.findAll()).hasSize(2);

        // Tick 5 (t=1080s): Values drop below threshold -> auto-resolves open alerts!
        mqttThenIngest("kepware/onchange", PublishMode.ON_CHANGE,
                payload(1_700_000_080_000L, 65.0, 40.0));
        List<AlertEventEntity> afterRecovery = alertEventRepository.findAll();
        assertThat(afterRecovery).hasSize(2);
        assertThat(afterRecovery).allSatisfy(alert -> {
            assertThat(alert.getStatus()).isEqualTo(AlertStatus.RESOLVED);
            assertThat(alert.getResolvedAt()).isEqualTo(Instant.ofEpochMilli(1_700_000_080_000L));
        });
        assertThat(alertEvaluationService.getActiveFiringCount()).isEqualTo(0);
    }

    @Test
    void badQualityHoldsFiringAlertAndReplayedBreachIsNotStoredTwice() {
        AlertRuleResponse rule = alertRuleService.createRule(new AlertRuleRequest(
                "Overheat", "Single condition", "DemoChannel", "Device1",
                RuleType.STRUCTURED, AlertSeverity.CRITICAL,
                new ConditionGroup(LogicalOperator.AND,
                        List.of(SignalCondition.of("Tag01_Temperature", ConditionOperator.GT, 80.0)), List.of()),
                null, "Overheat on ${asset}", 0, true, true, null));

        String breach = payload(1_700_000_005_000L, 88.5, 55.0);
        mqttThenIngest("kepware/cycle", PublishMode.CYCLE, breach);
        assertThat(alertEventRepository.findAll()).singleElement()
                .satisfies(a -> assertThat(a.getStatus()).isEqualTo(AlertStatus.OPEN));

        // Temperature sensor goes bad: rule cannot see the value -> alert must stay OPEN, not auto-resolve.
        mqttThenIngest("kepware/onchange", PublishMode.ON_CHANGE, """
                {"timestamp": 1700000010000, "values": [
                  {"id": "DemoChannel.Device1.Sensors.Tag01_Temperature", "v": 0, "q": false, "t": 1700000010000}
                ]}
                """);
        assertThat(alertEventRepository.findAll()).singleElement()
                .satisfies(a -> assertThat(a.getStatus()).isEqualTo(AlertStatus.OPEN));

        // Replay of the original breach after in-memory state is lost -> same event time -> no second row.
        alertEvaluationService.clearStateForRule(rule.id());
        mqttThenIngest("kepware/cycle", PublishMode.CYCLE, breach);
        assertThat(alertEventRepository.findAll()).hasSize(1);
    }

    @Test
    void influxDbAlertStorageBuildsAccurateLineProtocolAndSafeSql() {
        InfluxDbTelemetryService telemetryStub = new InfluxDbTelemetryService(
                new InfluxDbProperties(false, "http://127.0.0.1:8181", "", "kepware_telemetry", "device_telemetry", null, null));
        InfluxDbAlertStorageService influxAlerts = new InfluxDbAlertStorageService(
                telemetryStub,
                new AlertProperties(true, false, new AlertProperties.Storage(true, true, "asset_alerts")));

        Point point = influxAlerts.buildAlertPoint(new AlertPointPayload(
                7L,
                "OverheatRule",
                "DemoChannel",
                "Device1",
                "ON_CHANGE",
                AlertSeverity.CRITICAL,
                AlertStatus.OPEN,
                "Temp exceeded 80",
                "Tag01_Temperature > 80.0",
                "{\"Tag01_Temperature\":88.5}",
                Instant.ofEpochMilli(1_700_000_005_000L)));

        String line = point.toLineProtocol(WritePrecision.MS);
        assertThat(line).startsWith(
                "asset_alerts,channel=DemoChannel,device=Device1,publish_mode=ON_CHANGE,rule_id=7,rule_name=OverheatRule,severity=CRITICAL,status=OPEN ");
        assertThat(line).contains("message=\"Temp exceeded 80\"");
        assertThat(line).endsWith(" 1700000005000");

        String sql = influxAlerts.buildQuerySql(
                "DemoChannel", "Device1", 7L, AlertSeverity.CRITICAL, AlertStatus.OPEN,
                "-24h", null, null, 50, true);
        assertThat(sql).isEqualTo(
                "SELECT * FROM \"asset_alerts\" WHERE time >= now() - INTERVAL '24 hours'"
                        + " AND channel = 'DemoChannel' AND device = 'Device1' AND rule_id = '7'"
                        + " AND severity = 'CRITICAL' AND status = 'OPEN' ORDER BY time DESC LIMIT 50");
    }

    private static String payload(long ts, double temp, double pressure) {
        return """
                {
                  "timestamp": %d,
                  "values": [
                    {"id": "DemoChannel.Device1.Sensors.Tag01_Temperature", "v": %s, "q": true, "t": %d},
                    {"id": "DemoChannel.Device1.Sensors.Tag02_Pressure", "v": %s, "q": true, "t": %d}
                  ]
                }
                """.formatted(ts, temp, ts, pressure, ts);
    }
}
