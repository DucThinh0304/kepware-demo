package com.fpt.kepware.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fpt.kepware.config.DurabilityProperties;
import com.fpt.kepware.config.ExternalMqttProperties;
import com.fpt.kepware.config.MqttProperties;
import com.fpt.kepware.controller.DurabilityController;
import com.fpt.kepware.dto.OpcUaTagWriteResponse;
import com.fpt.kepware.dto.alert.AlertRule;
import com.fpt.kepware.dto.alert.AlertSeverity;
import com.fpt.kepware.dto.alert.RuleType;
import com.fpt.kepware.repository.ExternalMqttOutboxRepository;
import com.fpt.kepware.service.alert.AlertEvaluationService;
import com.fpt.kepware.service.alert.AlertStorageDispatcher;
import com.fpt.kepware.service.alert.InfluxDbAlertStorageService;
import com.influxdb.v3.client.InfluxDBClient;

import org.eclipse.paho.client.mqttv3.IMqttClient;
import org.eclipse.paho.client.mqttv3.MqttMessage;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

@SpringBootTest(properties = {
        "mqtt.enabled=false",
        "mqtt.external.enabled=false",
        "durability.gap-check.enabled=false",
        "influxdb.enabled=false",
        "opcua.enabled=false",
        "alerts.rules.auto-reload-enabled=false",
        "datalogger.enabled=false"
})
class ExternalMqttBridgeServiceTest {

    @TempDir
    static Path tempDir;

    @DynamicPropertySource
    static void overrideTempPaths(DynamicPropertyRegistry registry) {
        registry.add("alerts.rules.directory", () -> tempDir.resolve("rules").toString());
        registry.add("alerts.storage.postgres-outbox-file", () -> tempDir.resolve("alerts-outbox.jsonl").toString());
        registry.add("alerts.storage.influx-dead-letter-file", () -> tempDir.resolve("alerts.lp").toString());
        registry.add("mqtt.external.disk-spool-file", () -> tempDir.resolve("external-outbox.jsonl").toString());
    }

    @Autowired
    private ExternalMqttOutboxRepository externalOutboxRepository;

    @Autowired
    private ObjectMapper objectMapper;

    @Test
    void gapDetectionReportsUnrecoverableGapsWithoutBackfill() {
        Instant prevTime = Instant.parse("2026-12-10T09:00:00Z");
        Instant gapTime = Instant.parse("2026-12-10T09:00:05Z");

        InfluxDbTelemetryService influx = mock(InfluxDbTelemetryService.class);
        when(influx.isEnabled()).thenReturn(true);
        when(influx.getClient()).thenReturn(mock(InfluxDBClient.class));
        when(influx.getTable()).thenReturn("device_telemetry");
        when(influx.queryRawSql(anyString(), anyInt())).thenReturn(List.of(Map.of(
                "channel", "SN-GAP-01",
                "device", "Pump_Gap",
                "prev_time", prevTime,
                "time", gapTime.toString()
        )));

        GapDetectionBackfillService gapService = new GapDetectionBackfillService(
                DurabilityProperties.defaults(), influx);

        Map<String, Object> result = gapService.runGapCheck(15);
        assertThat(result.get("detectedGaps")).isEqualTo(1);
        assertThat(result).doesNotContainKey("backfilledRows");
        assertThat(gapService.getMetrics().get("detectedGapsTotal")).isEqualTo(1L);
    }

    @Test
    void externalMqttBridgeQueuesDuringWanOutageDrainsOnReconnectAndDeduplicatesCommands() throws Exception {
        externalOutboxRepository.deleteAll();

        IMqttClient mockExternalClient = mock(IMqttClient.class);
        when(mockExternalClient.isConnected()).thenReturn(false);

        OpcUaClientService opcUa = mock(OpcUaClientService.class);
        when(opcUa.writeTag(null, "SN-01", "Pump_A", "speed", 50, null))
                .thenReturn(new OpcUaTagWriteResponse("ns=2;s=SN-01.Pump_A.speed", 50, "Int32", "GOOD", true));

        ExternalMqttProperties props = new ExternalMqttProperties(
                true, "tcp://127.0.0.1:1884", "ext-test", "", "", 1,
                "kepware/external/alerts", "kepware/external/command-acks", "kepware/external/commands",
                tempDir.resolve("ext-spool-test.jsonl").toString(), 5000, 1000);

        ExternalMqttBridgeService bridge = new ExternalMqttBridgeService(
                props, externalOutboxRepository, objectMapper, opcUa, mockExternalClient, Runnable::run);

        AlertRule rule = new AlertRule(
                10L, "Overheat", null, "SN-01", "Pump_A", RuleType.MVEL, AlertSeverity.CRITICAL,
                null, "temperature > 80", Set.of("temperature"), null, 0, true, true,
                Instant.EPOCH, Instant.EPOCH, "rules.csv");

        bridge.publishAlertEvent("ALERT_OPEN", rule, "CYCLE", "High temp", Instant.now());
        assertThat(bridge.getOutboundPendingCount()).isEqualTo(1);
        assertThat(bridge.flushOutboundQueue()).isZero();

        when(mockExternalClient.isConnected()).thenReturn(true);
        assertThat(bridge.flushOutboundQueue()).isEqualTo(1);
        assertThat(bridge.getOutboundPendingCount()).isZero();
        assertThat(bridge.getPublishedCount()).isEqualTo(1);

        String cmdJson = """
                {"commandId":"cmd-101","action":"OPCUA_WRITE","channel":"SN-01","device":"Pump_A","tag":"speed","value":50}
                """;
        MqttMessage msg1 = new MqttMessage(cmdJson.getBytes(StandardCharsets.UTF_8));
        msg1.setId(7);
        msg1.setQos(1);
        MqttMessage msg2 = new MqttMessage(cmdJson.getBytes(StandardCharsets.UTF_8));
        msg2.setId(8);
        msg2.setQos(1);

        bridge.messageArrived("kepware/external/commands", msg1);
        bridge.messageArrived("kepware/external/commands", msg2);

        verify(opcUa, times(1)).writeTag(null, "SN-01", "Pump_A", "speed", 50, null);
        verify(mockExternalClient).messageArrivedComplete(7, 1);
        verify(mockExternalClient).messageArrivedComplete(8, 1);
        assertThat(bridge.getCommandsProcessed()).isEqualTo(1);
        assertThat(bridge.getDuplicateCommandsSkipped()).isEqualTo(1);
        assertThat(bridge.flushOutboundQueue()).isEqualTo(1);
    }

    @Test
    void durabilityControllerHealthExcludesUpstreamRelaySection() {
        DurabilityController controller = new DurabilityController(
                new MqttProperties(true, "tcp://127.0.0.1:1883", "c1", "", "", 1, List.of(), 5000),
                mock(MqttSubscriberService.class),
                mock(ExternalMqttBridgeService.class),
                mock(TelemetryProcessingService.class),
                mock(InfluxDbTelemetryService.class),
                mock(AlertStorageDispatcher.class),
                mock(InfluxDbAlertStorageService.class),
                mock(AlertEvaluationService.class),
                new GapDetectionBackfillService(
                        DurabilityProperties.defaults(),
                        mock(InfluxDbTelemetryService.class)));

        Map<String, Object> health = controller.health();
        assertThat(health).containsKeys("localMqtt", "externalMqtt", "telemetry", "alerts", "gapDetection");
        assertThat(health).doesNotContainKey("upstreamRelay");
    }
}
