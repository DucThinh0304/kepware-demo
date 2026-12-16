package com.fpt.kepware.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.math.BigInteger;
import java.time.Instant;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fpt.kepware.config.DataLoggerProperties;
import com.fpt.kepware.config.InfluxDbProperties;
import com.fpt.kepware.config.TelemetryProperties;
import com.fpt.kepware.dto.PublishMode;
import com.fpt.kepware.service.KepwarePayloadParser.DeviceKey;
import com.fpt.kepware.service.onboarding.DeviceRegistryCache;
import com.fpt.kepware.service.onboarding.DeviceRegistryCache.RegisteredDeviceMeta;
import com.influxdb.v3.client.Point;
import com.influxdb.v3.client.write.WritePrecision;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class TelemetryPipelineTest {

    private final List<MqttLandingInbox.LandingRow> landed = new ArrayList<>();
    private KepwarePayloadParser parser;
    private DeviceSnapshotCache cache;
    private InfluxDbTelemetryService recordingInflux;
    private MqttLandingInbox recordingInbox;
    private TelemetryProcessingService processor;

    @BeforeEach
    void setUp() {
        landed.clear();
        parser = new KepwarePayloadParser(new ObjectMapper());
        cache = new DeviceSnapshotCache();
        InfluxDbProperties disabledInfluxProps = new InfluxDbProperties(
                false, "http://127.0.0.1:8181", "", "kepware_telemetry", "device_telemetry", null, null);
        recordingInflux = new InfluxDbTelemetryService(disabledInfluxProps);
        recordingInbox = new MqttLandingInbox(DataLoggerProperties.defaults()) {
            @Override
            protected void insertRows(List<LandingRow> rows) {
                landed.addAll(rows);
            }
        };
        processor = new TelemetryProcessingService(
                parser, cache, recordingInbox, new TelemetryProperties(10, true));
    }

    @Test
    void everyMqttValueLandsAsOneRowAndLiveViewMergesPartialUpdates() {
        // 1. Partial message (2 tags): both values land; nothing is held back for completeness any more.
        String partialPayload = """
                {
                  "timestamp": 1700000001000,
                  "values": [
                    {"id": "DemoChannel.Device1.Sensors.Tag01_Temperature", "v": 25, "q": true, "t": 1700000001000},
                    {"id": "DemoChannel.Device1.Sensors.Tag02_Pressure", "v": 30.5, "q": true, "t": 1700000001000}
                  ]
                }
                """;
        processor.processMessage("kepware/onchange", PublishMode.ON_CHANGE, partialPayload);
        assertThat(landed).hasSize(2);
        assertThat(landed).extracting(MqttLandingInbox.LandingRow::itemId).containsExactly(
                "DemoChannel.Device1.Sensors.Tag01_Temperature", "DemoChannel.Device1.Sensors.Tag02_Pressure");

        // 2. Full CYCLE message for 2 devices x 10 tags -> 20 rows from one message.
        processor.processMessage("kepware/cycle", PublishMode.CYCLE,
                buildPayload(1700000002000L, List.of("Device1", "Device2")));
        assertThat(landed).hasSize(22);

        // 3. One changed tag whose own time t differs from the publish time -> item_ts uses t.
        String singleTagChange = """
                {
                  "timestamp": 1700000005000,
                  "values": [
                    {"id": "DemoChannel.Device1.Sensors.Tag04_MotorSpeed", "v": 999, "q": true, "t": 1700000004321}
                  ]
                }
                """;
        processor.processMessage("kepware/onchange", PublishMode.ON_CHANGE, singleTagChange);
        MqttLandingInbox.LandingRow last = landed.getLast();
        assertThat(last.itemId()).isEqualTo("DemoChannel.Device1.Sensors.Tag04_MotorSpeed");
        assertThat(last.numValue()).isEqualTo(999.0);
        assertThat(last.itemTs()).isEqualTo(LocalDateTime.ofInstant(
                Instant.ofEpochMilli(1700000004321L), java.time.ZoneOffset.UTC));

        // Live view: full 10-tag snapshot with the changed tag merged in.
        Map<String, Object> live = cache.getSnapshot(new DeviceKey("DemoChannel", "Device1")).orElseThrow().tags();
        assertThat(live).hasSize(10);
        assertThat(live).containsEntry("Tag04_MotorSpeed", 999.0).containsEntry("Tag01_Temperature", 1.0);
    }

    @Test
    void badQualityValueLandsWithBadQualityAndLiveViewDropsStaleValue() {
        processor.processMessage("kepware/cycle", PublishMode.CYCLE, buildPayload(1700000002000L, List.of("Device1")));

        String badTemp = """
                {"timestamp": 1700000003000, "values": [
                  {"id": "DemoChannel.Device1.Sensors.Tag01_Temperature", "v": 1, "q": false, "t": 1700000003000}
                ]}
                """;
        processor.processMessage("kepware/onchange", PublishMode.ON_CHANGE, badTemp);

        MqttLandingInbox.LandingRow bad = landed.getLast();
        assertThat(bad.quality()).isEqualTo(MqttLandingInbox.QUALITY_BAD);
        assertThat(bad.numValue()).isNull();
        assertThat(bad.strValue()).isNull();
        assertThat(cache.getSnapshot(new DeviceKey("DemoChannel", "Device1")).orElseThrow().tags())
                .doesNotContainKey("Tag01_Temperature");

        String goodAgain = """
                {"timestamp": 1700000004000, "values": [
                  {"id": "DemoChannel.Device1.Sensors.Tag01_Temperature", "v": 42, "q": true, "t": 1700000004000}
                ]}
                """;
        processor.processMessage("kepware/onchange", PublishMode.ON_CHANGE, goodAgain);
        assertThat(landed.getLast().quality()).isEqualTo(MqttLandingInbox.QUALITY_GOOD);
        assertThat(cache.getSnapshot(new DeviceKey("DemoChannel", "Device1")).orElseThrow().tags())
                .containsEntry("Tag01_Temperature", 42.0);
    }

    @Test
    void buildPointFormatsAll10TagsIntoSingleInfluxV3LineProtocolRow() {
        Map<String, Object> tenTags = new LinkedHashMap<>();
        for (int i = 1; i <= 10; i++) {
            tenTags.put("Tag" + i, (double) i * 10);
        }

        Point point = recordingInflux.buildPoint(
                new DeviceKey("DemoChannel", "Device1"), PublishMode.ON_CHANGE, tenTags, 1700000005000L);
        String lineNs = point.toLineProtocol();
        String lineMs = point.toLineProtocol(WritePrecision.MS);

        assertThat(lineNs).startsWith("device_telemetry,channel=DemoChannel,device=Device1,publish_mode=ON_CHANGE ");
        for (int i = 1; i <= 10; i++) {
            assertThat(lineNs).contains("Tag" + i + "=" + (i * 10.0));
        }
        assertThat(lineNs).endsWith(" 1700000005000000000");
        assertThat(lineMs).endsWith(" 1700000005000");
    }

    @Test
    void buildQuerySqlGeneratesSafeInfluxV3SqlForRelativeRangeAndExplicitWindow() {
        String recentSql = recordingInflux.buildQuerySql(
                "DemoChannel", "Device1", PublishMode.ON_CHANGE, "-15m", null, null, 20, true);
        assertThat(recentSql).isEqualTo(
                "SELECT * FROM \"device_telemetry\" WHERE time >= now() - INTERVAL '15 minutes'"
                        + " AND channel = 'DemoChannel' AND device = 'Device1' AND publish_mode = 'ON_CHANGE'"
                        + " ORDER BY time DESC LIMIT 20");

        Instant start = Instant.parse("2026-11-26T10:00:00Z");
        Instant stop = Instant.parse("2026-11-26T12:00:00Z");
        String exportSql = recordingInflux.buildQuerySql(
                null, "Device2", null, "-1h", start, stop, 10000, false);
        assertThat(exportSql).isEqualTo(
                "SELECT * FROM \"device_telemetry\" WHERE time >= '2026-11-26T10:00:00Z'"
                        + " AND time <= '2026-11-26T12:00:00Z' AND device = 'Device2'"
                        + " ORDER BY time ASC LIMIT 10000");
    }

    @Test
    void buildQuerySqlRejectsUnsafeFiltersAndInvalidWindows() {
        assertThatThrownBy(() -> recordingInflux.buildQuerySql(
                null, "Device1' OR 1=1 --", null, "-15m", null, null, 10, true))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("device");

        assertThatThrownBy(() -> recordingInflux.buildQuerySql(
                null, "Device1", null, "15minutes", null, null, 10, true))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("range");

        Instant start = Instant.parse("2026-11-26T12:00:00Z");
        Instant stop = Instant.parse("2026-11-26T10:00:00Z");
        assertThatThrownBy(() -> recordingInflux.buildQuerySql(
                null, "Device1", null, null, start, stop, 10, false))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("stop");
    }

    @Test
    void onboardedDeviceOverridesGlobalExpectedTagsAndEnrichesInfluxPointWithBusinessMetadata() {
        DeviceRegistryCache registryCache = new DeviceRegistryCache(null);
        DeviceKey pumpKey = new DeviceKey("SN-PUMP-042", "Cooling_Pump");
        RegisteredDeviceMeta pumpMeta = new RegisteredDeviceMeta("SN-PUMP-042", "Pump", "Cooling Pump", 2);
        registryCache.register(pumpKey, pumpMeta);

        TelemetryProcessingService onboardedProcessor = new TelemetryProcessingService(
                parser, new DeviceSnapshotCache(), recordingInbox,
                new TelemetryProperties(10, true), registryCache);

        // Global expectedTagsPerDevice=10, but this onboarded pump monitors 2 metrics -> live view is complete.
        String twoTagPayload = """
                {
                  "timestamp": 1700000010000,
                  "values": [
                    {"id": "SN-PUMP-042.Cooling_Pump.Monitored.temperature", "v": 68.5, "q": true, "t": 1700000010000},
                    {"id": "SN-PUMP-042.Cooling_Pump.Monitored.pressure", "v": 41.2, "q": true, "t": 1700000010000}
                  ]
                }
                """;
        onboardedProcessor.processMessage("kepware/cycle", PublishMode.CYCLE, twoTagPayload);

        assertThat(landed).hasSize(2);
        assertThat(onboardedProcessor.getSnapshots().getFirst().complete()).isTrue();
        assertThat(onboardedProcessor.getSnapshots().getFirst().expectedTags()).isEqualTo(2);

        // Line protocol includes serial_number, device_type, device_name tags
        Point point = recordingInflux.buildPoint(
                pumpKey, PublishMode.CYCLE, Map.of("temperature", 68.5, "pressure", 41.2), 1700000010000L, pumpMeta);
        String line = point.toLineProtocol();
        assertThat(line).contains("serial_number=SN-PUMP-042");
        assertThat(line).contains("device_type=Pump");
        assertThat(line).contains("device_name=Cooling\\ Pump");

        // SQL builder supports serialNumber and deviceType business filters
        String businessSql = recordingInflux.buildQuerySql(
                null, null, "SN-PUMP-042", "Pump", null, "-15m", null, null, 20, true);
        assertThat(businessSql).contains("serial_number = 'SN-PUMP-042'");
        assertThat(businessSql).contains("device_type = 'Pump'");
    }

    @Test
    void formatTimestampNormalizesArrowTimestampTypesToIsoUtc() {
        assertThat(InfluxDbTelemetryService.formatTimestamp(Instant.parse("2026-11-26T16:30:00Z")))
                .isEqualTo("2026-11-26T16:30:00Z");
        assertThat(InfluxDbTelemetryService.formatTimestamp(LocalDateTime.of(2026, 11, 26, 16, 30, 0)))
                .isEqualTo("2026-11-26T16:30:00Z");
        assertThat(InfluxDbTelemetryService.formatTimestamp(BigInteger.valueOf(1700000005000L).multiply(BigInteger.valueOf(1_000_000L))))
                .isEqualTo("2023-11-14T22:13:25Z");
        assertThat(InfluxDbTelemetryService.formatTimestamp(1700000005000L))
                .isEqualTo("2023-11-14T22:13:25Z");
    }

    private static String buildPayload(long timestamp, List<String> devices) {
        String[] tagNames = {
                "Tag01_Temperature", "Tag02_Pressure", "Tag03_Vibration", "Tag04_MotorSpeed", "Tag05_Voltage",
                "Tag06_Current", "Tag07_FlowRate", "Tag08_Humidity", "Tag09_Power", "Tag10_StatusCode"
        };
        StringBuilder sb = new StringBuilder();
        sb.append("{\"timestamp\":").append(timestamp).append(",\"values\":[");
        boolean first = true;
        for (String device : devices) {
            for (int i = 0; i < tagNames.length; i++) {
                if (!first) sb.append(',');
                first = false;
                sb.append("{\"id\":\"DemoChannel.").append(device).append(".Sensors.").append(tagNames[i])
                        .append("\",\"v\":").append(i + 1)
                        .append(",\"q\":true,\"t\":").append(timestamp).append('}');
            }
        }
        sb.append("]}");
        return sb.toString();
    }
}
