package com.fpt.kepware.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fpt.kepware.config.InfluxDbProperties;
import com.fpt.kepware.config.MqttProperties;
import com.fpt.kepware.controller.TelemetryController;
import com.fpt.kepware.dto.PublishMode;
import com.fpt.kepware.dto.alert.ConditionGroup;
import com.fpt.kepware.dto.alert.ConditionOperator;
import com.fpt.kepware.dto.alert.CsvFilterExportRequest;
import com.fpt.kepware.dto.alert.SignalCondition;
import com.fpt.kepware.service.alert.AlertRuleService;
import com.fpt.kepware.service.alert.CsvFilterService;
import com.fpt.kepware.service.alert.MvelRuleEngine;
import com.fpt.kepware.service.alert.RuleExpressionBuilder;

import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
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
                false, "http://127.0.0.1:8181", "", "kepware_telemetry", "device_telemetry", null, null);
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

    @Test
    void controllerExportsDynamicallyFilteredCsvByMvelExpressionAndConditionGroup() throws Exception {
        Map<String, Object> rowLow = new LinkedHashMap<>();
        rowLow.put("time", "2026-11-26T16:00:00Z");
        rowLow.put("channel", "DemoChannel");
        rowLow.put("device", "Device1");
        rowLow.put("publish_mode", "CYCLE");
        rowLow.put("Tag01_Temperature", 42.0);

        Map<String, Object> rowHigh = new LinkedHashMap<>();
        rowHigh.put("time", "2026-11-26T16:00:02Z");
        rowHigh.put("channel", "DemoChannel");
        rowHigh.put("device", "Device1");
        rowHigh.put("publish_mode", "CYCLE");
        rowHigh.put("Tag01_Temperature", 91.5);

        InfluxDbProperties props = new InfluxDbProperties(
                false, "http://127.0.0.1:8181", "", "kepware_telemetry", "device_telemetry", null, null);
        InfluxDbTelemetryService stubInflux = new InfluxDbTelemetryService(props) {
            @Override
            public List<Map<String, Object>> queryForExport(
                    String channel, String device, PublishMode mode, String range, Instant start, Instant stop, int limit) {
                return List.of(rowLow, rowHigh);
            }
        };
        MvelRuleEngine mvelEngine = new MvelRuleEngine();
        RuleExpressionBuilder exprBuilder = new RuleExpressionBuilder();
        AlertRuleService ruleService = Mockito.mock(AlertRuleService.class);
        Mockito.when(ruleService.resolveDynamicExpression(Mockito.any(), Mockito.any(), Mockito.any()))
                .thenAnswer(inv -> {
                    String expr = inv.getArgument(0);
                    ConditionGroup group = inv.getArgument(1);
                    if (group != null) {
                        return exprBuilder.build(group).mvelExpression();
                    }
                    return expr;
                });

        MqttProperties mqttProps = new MqttProperties(
                false, "tcp://127.0.0.1:1883", "test", "", "", 1, List.of(), 5000);
        TelemetryController controller = new TelemetryController(
                null, null, stubInflux, csvExport, new CsvFilterService(mvelEngine),
                ruleService, new ObjectMapper(), mqttProps);

        // 1. GET /api/telemetry/export/csv?expression=...
        ResponseEntity<StreamingResponseBody> getFiltered = controller.exportCsv(
                "DemoChannel", "Device1", PublishMode.CYCLE, "-1h", null, null, 100,
                "Tag01_Temperature > 80.0", null);
        assertThat(getFiltered.getHeaders().getFirst("X-Total-Rows")).isEqualTo("2");
        assertThat(getFiltered.getHeaders().getFirst("X-Matched-Rows")).isEqualTo("1");
        assertThat(getFiltered.getHeaders().getFirst(HttpHeaders.CONTENT_DISPOSITION)).contains("_filtered.csv");

        ByteArrayOutputStream out1 = new ByteArrayOutputStream();
        getFiltered.getBody().writeTo(out1);
        assertThat(out1.toString(StandardCharsets.UTF_8)).isEqualTo(
                "time,channel,device,publish_mode,Tag01_Temperature\r\n"
                        + "2026-11-26T16:00:02Z,DemoChannel,Device1,CYCLE,91.5\r\n");

        // 2. POST /api/telemetry/export/csv/filtered with structured ConditionGroup
        CsvFilterExportRequest req = new CsvFilterExportRequest(
                "DemoChannel", "Device1", PublishMode.CYCLE, "-1h", null, null, 100,
                null, ConditionGroup.and(List.of(SignalCondition.of("Tag01_Temperature", ConditionOperator.LT, 50.0))), null);
        ResponseEntity<StreamingResponseBody> postFiltered = controller.exportFilteredCsv(req);
        assertThat(postFiltered.getHeaders().getFirst("X-Total-Rows")).isEqualTo("2");
        assertThat(postFiltered.getHeaders().getFirst("X-Matched-Rows")).isEqualTo("1");

        ByteArrayOutputStream out2 = new ByteArrayOutputStream();
        postFiltered.getBody().writeTo(out2);
        assertThat(out2.toString(StandardCharsets.UTF_8)).isEqualTo(
                "time,channel,device,publish_mode,Tag01_Temperature\r\n"
                        + "2026-11-26T16:00:00Z,DemoChannel,Device1,CYCLE,42.0\r\n");
    }

    @Test
    void omitsDynamicColumnsWhoseValuesAreAllNullAcrossRows() {
        Map<String, Object> row1 = new LinkedHashMap<>();
        row1.put("time", "2026-11-26T16:00:00Z");
        row1.put("channel", "DemoChannel");
        row1.put("device", "Device1");
        row1.put("publish_mode", "CYCLE");
        row1.put("Active_Temp", 0.0);
        row1.put("Active_Flag", false);
        row1.put("Deleted_Device_Tag", null);

        Map<String, Object> row2 = new LinkedHashMap<>();
        row2.put("time", "2026-11-26T16:00:02Z");
        row2.put("channel", "DemoChannel");
        row2.put("device", "Device2");
        row2.put("publish_mode", "CYCLE");
        row2.put("Active_Temp", null);
        row2.put("Active_Other", 12.5);
        row2.put("Deleted_Device_Tag", null);

        String csv = csvExport.toCsv(List.of(row1, row2));

        assertThat(csv).isEqualTo(
                "time,channel,device,publish_mode,Active_Flag,Active_Other,Active_Temp\r\n"
                        + "2026-11-26T16:00:00Z,DemoChannel,Device1,CYCLE,false,,0.0\r\n"
                        + "2026-11-26T16:00:02Z,DemoChannel,Device2,CYCLE,,12.5,\r\n");
    }
}
