package com.fpt.kepware.controller;

import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStreamWriter;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fpt.kepware.config.MqttProperties;
import com.fpt.kepware.dto.DeviceSnapshotResponse;
import com.fpt.kepware.dto.PublishMode;
import com.fpt.kepware.dto.alert.ConditionGroup;
import com.fpt.kepware.dto.alert.CsvFilterExportRequest;
import com.fpt.kepware.service.CsvExportService;
import com.fpt.kepware.service.InfluxDbTelemetryService;
import com.fpt.kepware.service.MqttSubscriberService;
import com.fpt.kepware.service.TelemetryProcessingService;
import com.fpt.kepware.service.alert.AlertRuleService;
import com.fpt.kepware.service.alert.CsvFilterService;

import jakarta.validation.Valid;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.ContentDisposition;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.multipart.MultipartFile;
import org.springframework.web.servlet.mvc.method.annotation.StreamingResponseBody;

/** Inspection, SQL query, dynamic MVEL CSV filtering, and CSV export endpoints for telemetry data. */
@RestController
@RequestMapping("/api/telemetry")
public class TelemetryController {

    private static final MediaType TEXT_CSV_UTF8 = new MediaType("text", "csv", StandardCharsets.UTF_8);

    private final MqttSubscriberService mqttSubscriber;
    private final TelemetryProcessingService processor;
    private final InfluxDbTelemetryService influxDb;
    private final CsvExportService csvExport;
    private final CsvFilterService csvFilterService;
    private final AlertRuleService alertRuleService;
    private final ObjectMapper objectMapper;
    private final MqttProperties mqttProperties;

    public TelemetryController(
            MqttSubscriberService mqttSubscriber,
            TelemetryProcessingService processor,
            InfluxDbTelemetryService influxDb,
            CsvExportService csvExport,
            MqttProperties mqttProperties) {
        this(mqttSubscriber, processor, influxDb, csvExport, null, null, null, mqttProperties);
    }

    @Autowired
    public TelemetryController(
            MqttSubscriberService mqttSubscriber,
            TelemetryProcessingService processor,
            InfluxDbTelemetryService influxDb,
            CsvExportService csvExport,
            CsvFilterService csvFilterService,
            AlertRuleService alertRuleService,
            ObjectMapper objectMapper,
            MqttProperties mqttProperties) {
        this.mqttSubscriber = mqttSubscriber;
        this.processor = processor;
        this.influxDb = influxDb;
        this.csvExport = csvExport;
        this.csvFilterService = csvFilterService;
        this.alertRuleService = alertRuleService;
        this.objectMapper = objectMapper;
        this.mqttProperties = mqttProperties;
    }

    @GetMapping("/status")
    public Map<String, Object> getStatus() {
        Map<String, Object> status = new LinkedHashMap<>();
        status.put("mqttEnabled", mqttProperties.enabled());
        status.put("mqttConnected", mqttSubscriber.isConnected());
        status.put("brokerUrl", mqttProperties.brokerUrl());
        status.put("subscriptions", mqttSubscriber.getSubscriptions());
        status.put("influxDbEnabled", influxDb.isEnabled());
        status.put("influxDbHost", influxDb.getHost());
        status.put("influxDbDatabase", influxDb.getDatabase());
        status.put("influxDbTable", influxDb.getTable());
        status.put("messagesReceived", processor.getMessagesReceived());
        status.put("skippedIncomplete", processor.getSkippedIncomplete());
        status.put("rawDeadLettered", processor.getRawDeadLettered());
        status.put("syncLagMs", processor.getSyncLagMs());
        status.put("cycleWrites", influxDb.getCycleWrites());
        status.put("onChangeWrites", influxDb.getOnChangeWrites());
        status.put("failedWrites", influxDb.getFailedWrites());
        status.put("deadLetteredWrites", influxDb.getDeadLetteredWrites());
        status.put("queuedMessages", influxDb.getQueuedMessages());
        status.put("snapshots", processor.getSnapshots());
        return status;
    }

    @GetMapping("/snapshots")
    public List<DeviceSnapshotResponse> getSnapshots() {
        return processor.getSnapshots();
    }

    @DeleteMapping("/snapshots")
    public ResponseEntity<Void> clearSnapshots() {
        processor.clearSnapshots();
        return ResponseEntity.noContent().build();
    }

    /**
     * Queries recent data points from InfluxDB 3 (each entry = 1 timestamp with all 10 tag columns).
     * Example: GET /api/telemetry/query?device=Device1&mode=ON_CHANGE&range=-15m&limit=10
     */
    @GetMapping("/query")
    public List<Map<String, Object>> queryRecent(
            @RequestParam(required = false) String channel,
            @RequestParam(required = false) String device,
            @RequestParam(required = false) String serialNumber,
            @RequestParam(required = false) String deviceType,
            @RequestParam(required = false) PublishMode mode,
            @RequestParam(defaultValue = "-15m") String range,
            @RequestParam(required = false) String start,
            @RequestParam(required = false) String stop,
            @RequestParam(defaultValue = "20") int limit) {
        boolean hasBusinessFilter = (serialNumber != null && !serialNumber.isBlank())
                || (deviceType != null && !deviceType.isBlank());
        return hasBusinessFilter
                ? influxDb.queryRecent(
                        channel, device, serialNumber, deviceType, mode, range,
                        parseInstant(start, "start"), parseInstant(stop, "stop"), limit)
                : influxDb.queryRecent(
                        channel, device, mode, range,
                        parseInstant(start, "start"), parseInstant(stop, "stop"), limit);
    }

    public ResponseEntity<StreamingResponseBody> exportCsv(
            String channel,
            String device,
            PublishMode mode,
            String range,
            String start,
            String stop,
            int limit) {
        return exportCsv(channel, device, null, null, mode, range, start, stop, limit, null, null, null);
    }

    public ResponseEntity<StreamingResponseBody> exportCsv(
            String channel,
            String device,
            PublishMode mode,
            String range,
            String start,
            String stop,
            int limit,
            String expression,
            Long ruleId) {
        return exportCsv(channel, device, null, null, mode, range, start, stop, limit, expression, ruleId, null);
    }

    /**
     * Exports InfluxDB 3 telemetry data as a downloadable UTF-8 CSV file (Excel/Pandas ready).
     * Supports relative range (-1h, -24h), ISO-8601 UTC start/stop timestamps, business filters
     * ({@code serialNumber}, {@code deviceType}), and optional dynamic MVEL filtering via
     * {@code expression} or {@code ruleId}.
     */
    @GetMapping(value = "/export/csv", produces = "text/csv;charset=UTF-8")
    public ResponseEntity<StreamingResponseBody> exportCsv(
            @RequestParam(required = false) String channel,
            @RequestParam(required = false) String device,
            @RequestParam(required = false) String serialNumber,
            @RequestParam(required = false) String deviceType,
            @RequestParam(required = false) PublishMode mode,
            @RequestParam(defaultValue = "-1h") String range,
            @RequestParam(required = false) String start,
            @RequestParam(required = false) String stop,
            @RequestParam(defaultValue = "10000") int limit,
            @RequestParam(required = false) String expression,
            @RequestParam(required = false) Long ruleId,
            @RequestParam(required = false) List<String> tags) {
        boolean filtered = (expression != null && !expression.isBlank()) || ruleId != null;
        String resolvedExpr = filtered
                ? alertRuleService.resolveDynamicExpression(expression, null, ruleId)
                : null;

        List<Map<String, Object>> rows = (serialNumber != null && !serialNumber.isBlank())
                || (deviceType != null && !deviceType.isBlank())
                ? influxDb.queryForExport(
                        channel, device, serialNumber, deviceType, mode, range,
                        parseInstant(start, "start"), parseInstant(stop, "stop"), limit)
                : influxDb.queryForExport(
                        channel, device, mode, range,
                        parseInstant(start, "start"), parseInstant(stop, "stop"), limit);
        int totalRows = rows.size();

        if (filtered) {
            rows = csvFilterService.filterRows(rows, resolvedExpr);
        }
        // after the MVEL filter, which may reference tags that are not exported
        rows = CsvExportService.selectTags(rows, tags);

        String nameChannel = (serialNumber != null && !serialNumber.isBlank()) ? serialNumber : channel;
        String baseFilename = csvExport.buildFilename(nameChannel, device, mode, Instant.now());
        String filename = filtered ? baseFilename.replace(".csv", "_filtered.csv") : baseFilename;

        List<Map<String, Object>> exportRows = rows;
        StreamingResponseBody body = outputStream -> {
            BufferedWriter writer = new BufferedWriter(new OutputStreamWriter(outputStream, StandardCharsets.UTF_8));
            csvExport.writeCsv(exportRows, writer);
            writer.flush();
        };

        ResponseEntity.BodyBuilder builder = ResponseEntity.ok()
                .contentType(TEXT_CSV_UTF8)
                .header(HttpHeaders.CONTENT_DISPOSITION,
                        ContentDisposition.attachment().filename(filename).build().toString())
                .header("X-Total-Rows", String.valueOf(totalRows))
                .header("X-Matched-Rows", String.valueOf(exportRows.size()));

        return builder.body(body);
    }

    /**
     * Exports InfluxDB 3 telemetry rows filtered dynamically by an MVEL expression, structured ConditionGroup,
     * or persisted ruleId, returning a new filtered UTF-8 CSV file.
     */
    @PostMapping(value = "/export/csv/filtered", produces = "text/csv;charset=UTF-8")
    public ResponseEntity<StreamingResponseBody> exportFilteredCsv(
            @Valid @RequestBody CsvFilterExportRequest request) {
        String resolvedExpr = alertRuleService.resolveDynamicExpression(
                request.expression(), request.conditionGroup(), request.ruleId());

        List<Map<String, Object>> rawRows = influxDb.queryForExport(
                request.channel(),
                request.device(),
                request.mode(),
                request.resolvedRange(),
                parseInstant(request.start(), "start"),
                parseInstant(request.stop(), "stop"),
                request.resolvedLimit());

        List<Map<String, Object>> matchedRows = csvFilterService.filterRows(rawRows, resolvedExpr);
        String filename = csvExport.buildFilename(
                request.channel(), request.device(), request.mode(), Instant.now())
                .replace(".csv", "_filtered.csv");

        StreamingResponseBody body = outputStream -> {
            BufferedWriter writer = new BufferedWriter(new OutputStreamWriter(outputStream, StandardCharsets.UTF_8));
            csvExport.writeCsv(matchedRows, writer);
            writer.flush();
        };

        return ResponseEntity.ok()
                .contentType(TEXT_CSV_UTF8)
                .header(HttpHeaders.CONTENT_DISPOSITION,
                        ContentDisposition.attachment().filename(filename).build().toString())
                .header("X-Total-Rows", String.valueOf(rawRows.size()))
                .header("X-Matched-Rows", String.valueOf(matchedRows.size()))
                .body(body);
    }

    /**
     * Applies a dynamic MVEL condition (or structured ConditionGroup JSON / saved ruleId) to an uploaded
     * CSV file and returns a new filtered CSV file containing only the matching rows.
     */
    @PostMapping(
            value = "/filter/csv",
            consumes = MediaType.MULTIPART_FORM_DATA_VALUE,
            produces = "text/csv;charset=UTF-8")
    public ResponseEntity<byte[]> filterUploadedCsv(
            @RequestParam("file") MultipartFile file,
            @RequestParam(required = false) String expression,
            @RequestParam(required = false) String conditionGroupJson,
            @RequestParam(required = false) Long ruleId) throws IOException {
        if (file == null || file.isEmpty()) {
            throw new IllegalArgumentException("Uploaded CSV 'file' must not be empty");
        }

        ConditionGroup parsedGroup = null;
        if (conditionGroupJson != null && !conditionGroupJson.isBlank()) {
            try {
                parsedGroup = objectMapper.readValue(conditionGroupJson, ConditionGroup.class);
            } catch (Exception e) {
                throw new IllegalArgumentException("Invalid 'conditionGroupJson' payload: " + e.getMessage(), e);
            }
        }

        String resolvedExpr = alertRuleService.resolveDynamicExpression(expression, parsedGroup, ruleId);

        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        CsvFilterService.FilterResult result;
        try (BufferedReader reader = new BufferedReader(
                new InputStreamReader(file.getInputStream(), StandardCharsets.UTF_8));
             BufferedWriter writer = new BufferedWriter(new OutputStreamWriter(baos, StandardCharsets.UTF_8))) {
            result = csvFilterService.filterCsv(reader, writer, resolvedExpr);
        }

        String filteredFilename = csvFilterService.buildFilteredFilename(file.getOriginalFilename(), Instant.now());

        return ResponseEntity.ok()
                .contentType(TEXT_CSV_UTF8)
                .header(HttpHeaders.CONTENT_DISPOSITION,
                        ContentDisposition.attachment().filename(filteredFilename).build().toString())
                .header("X-Total-Rows", String.valueOf(result.totalRows()))
                .header("X-Matched-Rows", String.valueOf(result.matchedRows()))
                .body(baos.toByteArray());
    }

    private static Instant parseInstant(String raw, String paramName) {
        if (raw == null || raw.isBlank()) {
            return null;
        }
        try {
            return Instant.parse(raw.trim());
        } catch (DateTimeParseException e) {
            throw new IllegalArgumentException(
                    "Invalid ISO-8601 UTC timestamp for '" + paramName + "' (example: 2026-11-26T16:00:00Z)");
        }
    }
}
