package com.fpt.kepware.controller;

import java.io.BufferedWriter;
import java.io.OutputStreamWriter;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import com.fpt.kepware.dto.alert.AcknowledgeAlertRequest;
import com.fpt.kepware.dto.alert.AlertEventResponse;
import com.fpt.kepware.dto.alert.AlertRuleCacheStatusResponse;
import com.fpt.kepware.dto.alert.AlertSeverity;
import com.fpt.kepware.dto.alert.AlertStatus;
import com.fpt.kepware.service.CsvExportService;
import com.fpt.kepware.service.alert.AlertEvaluationService;
import com.fpt.kepware.service.alert.AlertRuleService;
import com.fpt.kepware.service.alert.AlertStorageDispatcher;

import jakarta.validation.Valid;

import org.springframework.data.domain.Page;
import org.springframework.http.ContentDisposition;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.servlet.mvc.method.annotation.StreamingResponseBody;

/**
 * Operational alert management (PostgreSQL) and time-series alert analytics/CSV export (InfluxDB 3).
 */
@RestController
@RequestMapping("/api/alerts")
public class AlertController {

    private static final MediaType TEXT_CSV_UTF8 = new MediaType("text", "csv", StandardCharsets.UTF_8);
    private static final DateTimeFormatter FILE_TS = DateTimeFormatter.ofPattern("yyyyMMdd_HHmmss")
            .withZone(ZoneOffset.UTC);

    private final AlertStorageDispatcher storageDispatcher;
    private final AlertEvaluationService evaluationService;
    private final AlertRuleService alertRuleService;
    private final CsvExportService csvExportService;

    public AlertController(
            AlertStorageDispatcher storageDispatcher,
            AlertEvaluationService evaluationService,
            AlertRuleService alertRuleService,
            CsvExportService csvExportService) {
        this.storageDispatcher = storageDispatcher;
        this.evaluationService = evaluationService;
        this.alertRuleService = alertRuleService;
        this.csvExportService = csvExportService;
    }

    @GetMapping
    public Page<AlertEventResponse> listAlerts(
            @RequestParam(required = false) String channelName,
            @RequestParam(required = false) String assetName,
            @RequestParam(required = false) Long ruleId,
            @RequestParam(required = false) AlertSeverity severity,
            @RequestParam(required = false) AlertStatus status,
            @RequestParam(required = false) String start,
            @RequestParam(required = false) String stop,
            @RequestParam(defaultValue = "0") int page,
            @RequestParam(defaultValue = "20") int size) {
        return storageDispatcher.queryPostgresAlerts(
                channelName,
                assetName,
                ruleId,
                severity,
                status,
                parseInstant(start, "start"),
                parseInstant(stop, "stop"),
                page,
                size);
    }

    @GetMapping("/{id}")
    public AlertEventResponse getAlert(@PathVariable Long id) {
        return storageDispatcher.getPostgresAlert(id);
    }

    @PutMapping("/{id}/acknowledge")
    public AlertEventResponse acknowledgeAlert(
            @PathVariable Long id,
            @Valid @RequestBody(required = false) AcknowledgeAlertRequest request) {
        return storageDispatcher.acknowledgeAlert(id, request);
    }

    @PutMapping("/{id}/resolve")
    public AlertEventResponse resolveAlert(@PathVariable Long id) {
        AlertEventResponse resolved = storageDispatcher.resolveAlertManually(id);
        evaluationService.clearStateForRule(resolved.ruleId());
        return resolved;
    }

    /**
     * Queries time-series alert events directly from InfluxDB 3 Core (default table: asset_alerts).
     */
    @GetMapping("/timeseries")
    public List<Map<String, Object>> queryTimeSeriesAlerts(
            @RequestParam(required = false) String channel,
            @RequestParam(required = false) String device,
            @RequestParam(required = false) Long ruleId,
            @RequestParam(required = false) AlertSeverity severity,
            @RequestParam(required = false) AlertStatus status,
            @RequestParam(defaultValue = "-24h") String range,
            @RequestParam(required = false) String start,
            @RequestParam(required = false) String stop,
            @RequestParam(defaultValue = "50") int limit) {
        return storageDispatcher.queryTimeSeriesAlerts(
                channel, device, ruleId, severity, status, range,
                parseInstant(start, "start"), parseInstant(stop, "stop"), limit);
    }

    /**
     * Exports alert history as UTF-8 CSV from either InfluxDB 3 (source=influxdb) or PostgreSQL (source=postgres).
     */
    @GetMapping(value = "/export/csv", produces = "text/csv;charset=UTF-8")
    public ResponseEntity<StreamingResponseBody> exportAlertsCsv(
            @RequestParam(required = false) String source,
            @RequestParam(required = false) String channel,
            @RequestParam(required = false) String device,
            @RequestParam(required = false) Long ruleId,
            @RequestParam(required = false) AlertSeverity severity,
            @RequestParam(required = false) AlertStatus status,
            @RequestParam(defaultValue = "-24h") String range,
            @RequestParam(required = false) String start,
            @RequestParam(required = false) String stop,
            @RequestParam(defaultValue = "1000") int limit) {
        Instant parsedStart = parseInstant(start, "start");
        Instant parsedStop = parseInstant(stop, "stop");

        boolean useInflux = "influxdb".equalsIgnoreCase(source)
                || ((source == null || source.isBlank()) && storageDispatcher.isInfluxAlertsActive());

        List<Map<String, Object>> rows = useInflux
                ? storageDispatcher.queryTimeSeriesAlertsForExport(
                        channel, device, ruleId, severity, status, range, parsedStart, parsedStop, limit)
                : storageDispatcher.queryPostgresAlertsForExport(
                        channel, device, ruleId, severity, status, parsedStart, parsedStop, limit);

        String filename = "alerts_" + (useInflux ? "influxdb_" : "postgres_") + FILE_TS.format(Instant.now()) + ".csv";
        StreamingResponseBody body = outputStream -> {
            BufferedWriter writer = new BufferedWriter(new OutputStreamWriter(outputStream, StandardCharsets.UTF_8));
            csvExportService.writeCsv(rows, writer);
            writer.flush();
        };

        return ResponseEntity.ok()
                .contentType(TEXT_CSV_UTF8)
                .header(HttpHeaders.CONTENT_DISPOSITION,
                        ContentDisposition.attachment().filename(filename).build().toString())
                .body(body);
    }

    @GetMapping("/status")
    public Map<String, Object> getAlertEngineStatus() {
        AlertRuleCacheStatusResponse ruleCache = alertRuleService.getCacheStatus();
        Map<String, Object> status = new LinkedHashMap<>();
        status.put("alertsEnabled", evaluationService.isEnabled());
        status.put("rulesDirectory", ruleCache.directory());
        status.put("cachedRulesCount", ruleCache.totalRules());
        status.put("enabledCachedRulesCount", ruleCache.enabledRules());
        status.put("postgresAlertsEnabled", storageDispatcher.isPostgresAlertsEnabled());
        status.put("influxDbAlertsActive", storageDispatcher.isInfluxAlertsActive());
        status.put("influxDbAlertsTable", storageDispatcher.getInfluxAlertsTable());
        status.put("rulesEvaluated", evaluationService.getRulesEvaluated());
        status.put("alertsTriggered", evaluationService.getAlertsTriggered());
        status.put("alertsResolved", evaluationService.getAlertsResolved());
        status.put("evaluationErrors", evaluationService.getEvaluationErrors());
        status.put("activeFiringAlerts", evaluationService.getActiveFiringCount());
        status.put("postgresAlertWrites", storageDispatcher.getPostgresWrites());
        status.put("postgresAlertFailures", storageDispatcher.getPostgresFailures());
        status.put("influxAlertWrites", storageDispatcher.getInfluxWrites());
        status.put("influxAlertFailures", storageDispatcher.getInfluxFailures());
        return status;
    }

    private static Instant parseInstant(String raw, String paramName) {
        if (raw == null || raw.isBlank()) {
            return null;
        }
        try {
            return Instant.parse(raw.trim());
        } catch (DateTimeParseException e) {
            throw new IllegalArgumentException(
                    "Invalid ISO-8601 UTC timestamp for '" + paramName + "' (example: 2026-12-01T10:00:00Z)");
        }
    }
}
