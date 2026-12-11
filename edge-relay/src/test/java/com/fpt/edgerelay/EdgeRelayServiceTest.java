package com.fpt.edgerelay;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fpt.edgerelay.config.EdgeRelayProperties;
import com.fpt.edgerelay.controller.RelayController;
import com.fpt.edgerelay.dto.RelayDeviceRequest;
import com.fpt.edgerelay.dto.RelayHistoryItem;
import com.fpt.edgerelay.dto.TagValueReading;
import com.fpt.edgerelay.entity.RelayCursorEntity;
import com.fpt.edgerelay.entity.RelayTelemetryEntity;
import com.fpt.edgerelay.repository.RelayCursorRepository;
import com.fpt.edgerelay.repository.RelayDeviceRepository;
import com.fpt.edgerelay.repository.RelayTelemetryRepository;
import com.fpt.edgerelay.service.EdgeOpcUaClient;
import com.fpt.edgerelay.service.RelayCollectorService;
import com.fpt.edgerelay.service.RelayMqttPublisherService;

import org.eclipse.paho.client.mqttv3.IMqttClient;
import org.eclipse.paho.client.mqttv3.MqttException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;

@SpringBootTest
class EdgeRelayServiceTest {

    @Autowired
    private RelayDeviceRepository deviceRepository;

    @Autowired
    private RelayTelemetryRepository telemetryRepository;

    @Autowired
    private RelayCursorRepository cursorRepository;

    private final ObjectMapper objectMapper = new ObjectMapper().findAndRegisterModules();

    @BeforeEach
    void cleanDb() {
        cursorRepository.deleteAll();
        telemetryRepository.deleteAll();
        deviceRepository.deleteAll();
    }

    @Test
    void registersDevicesPollsOpcUaSkipsUnchangedOnChangeAndPrunesRetention() {
        EdgeOpcUaClient opcUa = mock(EdgeOpcUaClient.class);
        AtomicLong tempVal = new AtomicLong(60);
        when(opcUa.readTags(List.of("SN-CYC-01.Pump_A.Monitored.temperature"))).thenAnswer(inv -> List.of(
                new TagValueReading("temperature", (double) tempVal.incrementAndGet(), true, Instant.now())));
        when(opcUa.readTags(List.of("SN-OC-01.Motor_B.Monitored.vibration"))).thenReturn(List.of(
                new TagValueReading("vibration", 2.5, true, Instant.parse("2026-12-10T06:00:00Z"))));

        RelayCollectorService collector = new RelayCollectorService(
                EdgeRelayProperties.defaults(), deviceRepository, telemetryRepository, opcUa, objectMapper);

        collector.upsertDevice(new RelayDeviceRequest(
                "SN-CYC-01", "SN-CYC-01", "Pump_A", "Monitored", "CYCLE", List.of("temperature"), true));
        collector.upsertDevice(new RelayDeviceRequest(
                "SN-OC-01", "SN-OC-01", "Motor_B", "Monitored", "ON_CHANGE", List.of("vibration"), true));

        assertThat(collector.listDevices()).hasSize(2);
        assertThat(collector.pollOnce()).isEqualTo(2);
        assertThat(collector.pollOnce()).isEqualTo(1); // ON_CHANGE unchanged skipped
        assertThat(telemetryRepository.count()).isEqualTo(3);

        // Old row (10d) pruned by 7d retention
        RelayTelemetryEntity expired = new RelayTelemetryEntity();
        expired.setDbInsertTime(Instant.now().minusSeconds(10 * 86_400L));
        expired.setEventTimestamp(Instant.now().minusSeconds(10 * 86_400L));
        expired.setChannel("SN-CYC-01");
        expired.setDevice("Pump_A");
        expired.setPublishMode("CYCLE");
        expired.setPayloadJson("{}");
        telemetryRepository.save(expired);

        assertThat(collector.pruneExpiredRows()).isEqualTo(1);
        assertThat(telemetryRepository.count()).isEqualTo(3);
        assertThat(collector.deleteDevice("SN-OC-01")).isTrue();
        assertThat(collector.listDevices()).hasSize(1);
    }

    @Test
    void publishesQos1AdvancesCursorOnAckAndReplays25sOverlapOnReconnect() throws Exception {
        Instant t1 = Instant.parse("2026-12-10T08:00:00Z");
        Instant t2 = Instant.parse("2026-12-10T08:00:10Z");
        Instant t3 = Instant.parse("2026-12-10T08:00:20Z");

        relayRow(t1, "SN-01", "Pump_A", "CYCLE", 70.0);
        RelayTelemetryEntity r2 = relayRow(t2, "SN-01", "Pump_A", "CYCLE", 71.0);

        IMqttClient mockClient = mock(IMqttClient.class);
        when(mockClient.isConnected()).thenReturn(true);

        RelayMqttPublisherService publisher = new RelayMqttPublisherService(
                EdgeRelayProperties.defaults(), telemetryRepository, cursorRepository, objectMapper, mockClient);

        assertThat(publisher.publishPending()).isEqualTo(2);
        RelayCursorEntity cursor = cursorRepository.findById("local-mosquitto").orElseThrow();
        assertThat(cursor.getLastPubId()).isEqualTo(r2.getId());
        assertThat(cursor.getLastPubTime()).isEqualTo(t2);

        // Disconnect + buffer new row r3 while broker down
        publisher.connectionLost(new RuntimeException("broker killed"));
        RelayTelemetryEntity r3 = relayRow(t3, "SN-01", "Pump_A", "CYCLE", 72.0);
        assertThat(publisher.getPendingBacklog()).isEqualTo(1);

        // Reconnect triggers 25s overlap replay: r1, r2 ("replay":true) + r3
        publisher.connectComplete(true, "tcp://127.0.0.1:1883");
        assertThat(publisher.publishPending()).isEqualTo(3);
        assertThat(publisher.getOverlapReplays()).isEqualTo(1);
        assertThat(cursorRepository.findById("local-mosquitto").orElseThrow().getLastPubId()).isEqualTo(r3.getId());

        ArgumentCaptor<byte[]> payloadCaptor = ArgumentCaptor.forClass(byte[].class);
        verify(mockClient, times(5)).publish(eq("kepware/cycle"), payloadCaptor.capture(), eq(1), eq(false));
        List<String> sent = payloadCaptor.getAllValues().stream()
                .map(b -> new String(b, StandardCharsets.UTF_8))
                .toList();
        assertThat(sent.get(2)).contains("\"replay\":true");
        assertThat(sent.get(3)).contains("\"replay\":true");
        assertThat(sent.get(4)).doesNotContain("\"replay\":true");

        // Publish failure preserves cursor
        relayRow(t3.plusSeconds(5), "SN-01", "Pump_A", "CYCLE", 73.0);
        doThrow(new MqttException(MqttException.REASON_CODE_CLIENT_DISCONNECTING))
                .when(mockClient).publish(anyString(), any(), anyInt(), anyBoolean());
        assertThat(publisher.publishPending()).isZero();
        assertThat(cursorRepository.findById("local-mosquitto").orElseThrow().getLastPubId()).isEqualTo(r3.getId());
    }

    @Test
    void controllerExposesHealthAndHistoryWindowForBackfill() throws Exception {
        Instant t1 = Instant.parse("2026-12-10T09:00:00Z");
        Instant t2 = Instant.parse("2026-12-10T09:00:05Z");
        relayRow(t1, "SN-H1", "Pump_H", "CYCLE", 42.0);
        relayRow(t2, "SN-H1", "Pump_H", "CYCLE", 43.0);

        EdgeOpcUaClient opcUa = mock(EdgeOpcUaClient.class);
        RelayCollectorService collector = new RelayCollectorService(
                EdgeRelayProperties.defaults(), deviceRepository, telemetryRepository, opcUa, objectMapper);
        RelayMqttPublisherService publisher = new RelayMqttPublisherService(
                EdgeRelayProperties.defaults(), telemetryRepository, cursorRepository, objectMapper, mock(IMqttClient.class));
        RelayController controller = new RelayController(collector, publisher, opcUa);

        List<RelayHistoryItem> history = controller.history("SN-H1", "Pump_H", t1, t2);
        assertThat(history).hasSize(2);

        Map<String, Object> health = controller.health();
        assertThat(health).containsEntry("service", "edge-relay").containsEntry("reachable", true);
    }

    private RelayTelemetryEntity relayRow(Instant ts, String ch, String dev, String mode, double val) throws Exception {
        Map<String, Object> payload = Map.of(
                "thingName", ch + "." + dev,
                "channel", ch,
                "device", dev,
                "timestamp", ts.toEpochMilli(),
                "properties", Map.of("temperature", Map.of("v", val, "q", true, "t", ts.toEpochMilli())));
        RelayTelemetryEntity row = new RelayTelemetryEntity();
        row.setDbInsertTime(ts);
        row.setEventTimestamp(ts);
        row.setChannel(ch);
        row.setDevice(dev);
        row.setPublishMode(mode);
        row.setPayloadJson(objectMapper.writeValueAsString(payload));
        return telemetryRepository.save(row);
    }
}
