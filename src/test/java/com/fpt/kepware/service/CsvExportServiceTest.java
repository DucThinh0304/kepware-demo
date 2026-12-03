package com.fpt.kepware.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import com.fpt.kepware.config.InfluxDbProperties;
import com.fpt.kepware.config.MqttProperties;
import com.fpt.kepware.controller.TelemetryController;
import com.fpt.kepware.dto.PublishMode;

import org.junit.jupiter.api.Test;
import org.springframework.http.HttpHeaders;
import org.springframework.http.ResponseEntity;
import org.springframework.web.servlet.mvc.method.annotation.StreamingResponseBody;

class CsvExportServiceTest {

    private final CsvExportService csvExport = new CsvExportService();

    @Test
    void rendersWideFormatCsvWithSortedTagColumnsAndRfc4180Escaping() {
        Map<String, Object> row1 = new LinkedHashMap<>();
        row1.put("time", "2026-11-26T16:00:00Z");
        row1.put("channel", "DemoChannel");
        row1.put("device", "Device1");
        row1.put("publish_mode", "CYCLE");
        row1.put("Tag02_Pressure", 12.5);
        row1.put("Tag01_Temperature", 25.0);
        row1.put("Note", "hello, \"world\"");

        Map<String, Object> row2 = new LinkedHashMap<>();
        row2.put("time", "2026-11-26T16:00:02Z");
        row2.put("channel", "DemoChannel");
        row2.put("device", "Device2");
        row2.put("publish_mode", "ON_CHANGE");
        row2.put("Tag01_Temperature", 26.0);
        row2.put("Tag03_Vibration", 88.0);

        String csv = csvExport.toCsv(List.of(row1, row2));

        String expected = ""
                + "time,channel,device,publish_mode,Note,Tag01_Temperature,Tag02_Pressure,Tag03_Vibration\r\n"
                + "2026-11-26T16:00:00Z,DemoChannel,Device1,CYCLE,\"hello, \"\"world\"\"\",25.0,12.5,\r\n"
                + "2026-11-26T16:00:02Z,DemoChannel,Device2,ON_CHANGE,,26.0,,88.0\r\n";
        assertThat(csv).isEqualTo(expected);
    }

    @Test
    void rendersMetadataHeaderWhenRowsAreEmpty() {
        assertThat(csvExport.toCsv(List.of()))
                .isEqualTo("time,channel,device,publish_mode\r\n");
    }

    @Test
    void buildsSanitizedAttachmentFilename() {
        Instant ts = Instant.parse("2026-11-26T16:30:45Z");
        assertThat(csvExport.buildFilename("DemoChannel", "Device1", PublishMode.ON_CHANGE, ts))
                .isEqualTo("telemetry_DemoChannel_Device1_on_change_20261126_163045.csv");
        assertThat(csvExport.buildFilename(null, null, null, ts))
                .isEqualTo("telemetry_20261126_163045.csv");
    }

    @Test
    void controllerStreamsCsvWithAttachmentHeadersAndRejectsInvalidTimestamps() throws Exception {
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("time", "2026-11-26T16:00:00Z");
        row.put("channel", "DemoChannel");
        row.put("device", "Device1");
        row.put("publish_mode", "CYCLE");
        row.put("Tag01_Temperature", 42.0);

        InfluxDbProperties props = new InfluxDbProperties(
                false, "http://127.0.0.1:8181", "", "kepware_telemetry", "device_telemetry");
        InfluxDbTelemetryService stubInflux = new InfluxDbTelemetryService(props) {
            @Override
            public List<Map<String, Object>> queryForExport(
                    String channel, String device, PublishMode mode, String range, Instant start, Instant stop, int limit) {
                return List.of(row);
            }
        };
        MqttProperties mqttProps = new MqttProperties(
                false, "tcp://127.0.0.1:1883", "test", "", "", 1,
                List.of(
                        MqttProperties.TopicSubscription.of("kepware/cycle", PublishMode.CYCLE),
                        MqttProperties.TopicSubscription.of("kepware/onchange", PublishMode.ON_CHANGE)),
                5000);
        TelemetryController controller = new TelemetryController(null, null, stubInflux, csvExport, mqttProps);

        ResponseEntity<StreamingResponseBody> response = controller.exportCsv(
                "DemoChannel", "Device1", PublishMode.CYCLE, "-1h", null, null, 100);

        assertThat(response.getStatusCode().value()).isEqualTo(200);
        assertThat(response.getHeaders().getContentType().toString()).isEqualTo("text/csv;charset=UTF-8");
        assertThat(response.getHeaders().getFirst(HttpHeaders.CONTENT_DISPOSITION))
                .startsWith("attachment; filename=\"telemetry_DemoChannel_Device1_cycle_")
                .endsWith(".csv\"");

        ByteArrayOutputStream out = new ByteArrayOutputStream();
        response.getBody().writeTo(out);
        assertThat(out.toString(StandardCharsets.UTF_8)).isEqualTo(
                "time,channel,device,publish_mode,Tag01_Temperature\r\n"
                        + "2026-11-26T16:00:00Z,DemoChannel,Device1,CYCLE,42.0\r\n");

        assertThatThrownBy(() -> controller.exportCsv(null, null, null, "-1h", "not-a-timestamp", null, 100))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("start");
    }
}
