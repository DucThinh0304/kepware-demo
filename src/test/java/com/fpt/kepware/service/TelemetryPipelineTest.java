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

    private record WrittenPoint(DeviceKey deviceKey, PublishMode mode, Map<String, Object> tags, long timestampMs) {
    }

    private final List<WrittenPoint> written = new ArrayList<>();
    private final List<Integer> batchSizes = new ArrayList<>();
    private KepwarePayloadParser parser;
    private DeviceSnapshotCache cache;
    private InfluxDbTelemetryService recordingInflux;
    private TelemetryProcessingService processor;

    @BeforeEach
    void setUp() {
        written.clear();
        batchSizes.clear();
        parser = new KepwarePayloadParser(new ObjectMapper());
        cache = new DeviceSnapshotCache();
        InfluxDbProperties disabledInfluxProps = new InfluxDbProperties(
                false, "http://127.0.0.1:8181", "", "kepware_telemetry", "device_telemetry", null, null);
        recordingInflux = new InfluxDbTelemetryService(disabledInfluxProps) {
            @Override
            public void writeSnapshots(PublishMode mode, List<SnapshotRow> rows, Runnable ack) {
                if (!rows.isEmpty()) {
                    batchSizes.add(rows.size());
                }
                for (SnapshotRow row : rows) {
                    written.add(new WrittenPoint(row.deviceKey(), mode, new LinkedHashMap<>(row.fields()), row.timestampMs()));
                }
            }
        };
        processor = new TelemetryProcessingService(
                parser, cache, recordingInflux, new TelemetryProperties(10, true));
    }

    @Test
    void skipsPartialColdStartThenWritesFull10TagPointsForCycleAndOnChange() {
        // 1. Partial cold-start message with only 2 tags for Device1 -> buffered, NOT written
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
        assertThat(written).isEmpty();
        assertThat(processor.getSkippedIncomplete()).isEqualTo(1);

        // 2. Full CYCLE message with 10 tags for Device1 and 10 tags for Device2 -> writes 2 full 10-tag points
        String fullCyclePayload = buildPayload(1700000002000L, List.of("Device1", "Device2"));
        processor.processMessage("kepware/cycle", PublishMode.CYCLE, fullCyclePayload);

        assertThat(written).hasSize(2);
        assertThat(batchSizes).containsExactly(2); // both devices of one MQTT message -> one InfluxDB request
        assertThat(written.get(0).deviceKey()).isEqualTo(new DeviceKey("DemoChannel", "Device1"));
        assertThat(written.get(0).mode()).isEqualTo(PublishMode.CYCLE);
        assertThat(written.get(0).tags()).hasSize(10);
        assertThat(written.get(1).deviceKey()).isEqualTo(new DeviceKey("DemoChannel", "Device2"));
        assertThat(written.get(1).mode()).isEqualTo(PublishMode.CYCLE);
        assertThat(written.get(1).tags()).hasSize(10);

        // 3. ON_CHANGE message with ONLY 1 changed tag on Device1 -> writes 1 point for Device1 with ALL 10 tags!
        String singleTagChange = """
                {
                  "timestamp": 1700000005000,
                  "values": [
                    {"id": "DemoChannel.Device1.Sensors.Tag04_MotorSpeed", "v": 999, "q": true, "t": 1700000005000}
                  ]
                }
                """;
        processor.processMessage("kepware/onchange", PublishMode.ON_CHANGE, singleTagChange);

        assertThat(written).hasSize(3);
        WrittenPoint onChangePoint = written.get(2);
        assertThat(onChangePoint.deviceKey()).isEqualTo(new DeviceKey("DemoChannel", "Device1"));
        assertThat(onChangePoint.mode()).isEqualTo(PublishMode.ON_CHANGE);
        assertThat(onChangePoint.tags()).hasSize(10);
        assertThat(onChangePoint.tags().get("Tag04_MotorSpeed")).isEqualTo(999.0);
        assertThat(onChangePoint.tags().get("Tag01_Temperature")).isEqualTo(1.0);
    }

    @Test
    void badQualityTagIsDroppedFromRowInsteadOfRepeatingStaleValueAndRecoversWhenGood() {
        processor.processMessage("kepware/cycle", PublishMode.CYCLE, buildPayload(1700000002000L, List.of("Device1")));
        assertThat(written.getLast().tags()).containsEntry("Tag01_Temperature", 1.0);

        String badTemp = """
                {"timestamp": 1700000003000, "values": [
                  {"id": "DemoChannel.Device1.Sensors.Tag01_Temperature", "v": 1, "q": false, "t": 1700000003000}
                ]}
                """;
        processor.processMessage("kepware/onchange", PublishMode.ON_CHANGE, badTemp);

        // Device is still written (bad tag counts as known), but without the stale value.
        assertThat(written).hasSize(2);
        Map<String, Object> badRow = written.getLast().tags();
        assertThat(badRow).doesNotContainKey("Tag01_Temperature");
        assertThat(badRow).containsEntry(TelemetryProcessingService.BAD_QUALITY_FIELD, "Tag01_Temperature");
        assertThat(badRow).hasSize(10); // 9 good tags + bad_quality_tags marker

        String goodAgain = """
                {"timestamp": 1700000004000, "values": [
                  {"id": "DemoChannel.Device1.Sensors.Tag01_Temperature", "v": 42, "q": true, "t": 1700000004000}
                ]}
                """;
        processor.processMessage("kepware/onchange", PublishMode.ON_CHANGE, goodAgain);
        Map<String, Object> recovered = written.getLast().tags();
        assertThat(recovered).containsEntry("Tag01_Temperature", 42.0);
        assertThat(recovered).doesNotContainKey(TelemetryProcessingService.BAD_QUALITY_FIELD);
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
        List<RegisteredDeviceMeta> recordedMetas = new ArrayList<>();
        InfluxDbProperties disabledInfluxProps = new InfluxDbProperties(
                false, "http://127.0.0.1:8181", "", "kepware_telemetry", "device_telemetry", null, null);
        InfluxDbTelemetryService metaRecordingInflux = new InfluxDbTelemetryService(disabledInfluxProps) {
            @Override
            public void writeSnapshots(PublishMode mode, List<SnapshotRow> rows, Runnable ack) {
                for (SnapshotRow row : rows) {
                    written.add(new WrittenPoint(row.deviceKey(), mode, new LinkedHashMap<>(row.fields()), row.timestampMs()));
                    recordedMetas.add(row.meta());
                }
            }
        };

        DeviceRegistryCache registryCache = new DeviceRegistryCache(null);
        DeviceKey pumpKey = new DeviceKey("SN-PUMP-042", "Cooling_Pump");
        RegisteredDeviceMeta pumpMeta = new RegisteredDeviceMeta("SN-PUMP-042", "Pump", "Cooling Pump", 2);
        registryCache.register(pumpKey, pumpMeta);

        TelemetryProcessingService onboardedProcessor = new TelemetryProcessingService(
                parser, new DeviceSnapshotCache(), metaRecordingInflux,
                new TelemetryProperties(10, true), null, registryCache);

        // Even though global expectedTagsPerDevice=10, this onboarded pump only monitors 2 metrics -> writes immediately!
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

        assertThat(written).hasSize(1);
        assertThat(recordedMetas).containsExactly(pumpMeta);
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
