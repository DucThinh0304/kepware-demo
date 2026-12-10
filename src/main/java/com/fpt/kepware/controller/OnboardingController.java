package com.fpt.kepware.controller;

import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStreamWriter;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.List;
import java.util.Map;

import com.fpt.kepware.dto.PublishMode;
import com.fpt.kepware.dto.onboarding.BatchDeviceOnboardingRequest;
import com.fpt.kepware.dto.onboarding.DeviceDeletionResult;
import com.fpt.kepware.dto.onboarding.DeviceOnboardingRequest;
import com.fpt.kepware.dto.onboarding.DeviceProvisioningResult;
import com.fpt.kepware.dto.onboarding.DeviceTemplate;
import com.fpt.kepware.dto.onboarding.OnboardedDeviceResponse;
import com.fpt.kepware.dto.onboarding.OnboardingImportResponse;
import com.fpt.kepware.service.CsvExportService;
import com.fpt.kepware.service.onboarding.DeviceOnboardingService;
import com.fpt.kepware.service.onboarding.DeviceTemplateCatalog;

import jakarta.validation.Valid;

import org.springframework.http.ContentDisposition;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.multipart.MultipartFile;
import org.springframework.web.servlet.mvc.method.annotation.StreamingResponseBody;

/**
 * Business-level CSV and JSON REST device onboarding, device template management,
 * and serial-number-based telemetry lookup endpoints.
 */
@RestController
@RequestMapping("/api/onboarding")
public class OnboardingController {

    private static final MediaType TEXT_CSV_UTF8 = new MediaType("text", "csv", StandardCharsets.UTF_8);

    private final DeviceOnboardingService onboardingService;
    private final DeviceTemplateCatalog templateCatalog;
    private final CsvExportService csvExportService;

    public OnboardingController(
            DeviceOnboardingService onboardingService,
            DeviceTemplateCatalog templateCatalog,
            CsvExportService csvExportService) {
        this.onboardingService = onboardingService;
        this.templateCatalog = templateCatalog;
        this.csvExportService = csvExportService;
    }

    /**
     * Uploads a client CSV (device_type, serial_number, device_name, monitors) to preview
     * ({@code dryRun=true}) or idempotently provision Kepware + PostgreSQL + IoT Gateway items.
     */
    @PostMapping(value = "/import", consumes = MediaType.MULTIPART_FORM_DATA_VALUE)
    public OnboardingImportResponse importDevicesCsv(
            @RequestParam("file") MultipartFile file,
            @RequestParam(defaultValue = "false") boolean dryRun) throws IOException {
        if (file == null || file.isEmpty()) {
            throw new IllegalArgumentException("Uploaded CSV 'file' must not be empty");
        }
        try (BufferedReader reader = new BufferedReader(
                new InputStreamReader(file.getInputStream(), StandardCharsets.UTF_8))) {
            return onboardingService.importCsv(reader, dryRun);
        }
    }

    /**
     * Batch JSON onboarding endpoint accepting multiple devices in a single JSON payload
     * ({@code {"devices": [...]}}) to preview ({@code dryRun=true}) or idempotently provision
     * Kepware + PostgreSQL + IoT Gateway items.
     */
    @PostMapping(value = "/import", consumes = MediaType.APPLICATION_JSON_VALUE)
    public OnboardingImportResponse importDevicesJson(
            @Valid @RequestBody BatchDeviceOnboardingRequest request,
            @RequestParam(defaultValue = "false") boolean dryRun) {
        return onboardingService.importDevices(request.devices(), dryRun);
    }

    /**
     * Single-device JSON REST onboarding / idempotent upsert endpoint.
     */
    @PostMapping(value = "/devices", consumes = MediaType.APPLICATION_JSON_VALUE)
    public DeviceProvisioningResult onboardDeviceJson(
            @Valid @RequestBody DeviceOnboardingRequest request,
            @RequestParam(defaultValue = "false") boolean dryRun) {
        return onboardingService.onboardDevice(request, dryRun);
    }

    @GetMapping("/devices")
    public List<OnboardedDeviceResponse> listDevices(
            @RequestParam(required = false) String deviceType,
            @RequestParam(required = false) String search) {
        return onboardingService.listDevices(deviceType, search);
    }

    @GetMapping("/devices/{serialNumber}")
    public OnboardedDeviceResponse getDevice(@PathVariable String serialNumber) {
        return onboardingService.getDeviceBySerial(serialNumber);
    }

    /**
     * Deletes an onboarded device from PostgreSQL and in-memory caches, and by default
     * removes its Kepware IoT Gateway items and dedicated 1:1 channel (leaving shared MQTT agents intact).
     */
    @DeleteMapping("/devices/{serialNumber}")
    public DeviceDeletionResult deleteDevice(
            @PathVariable String serialNumber,
            @RequestParam(defaultValue = "true") boolean deleteFromKepware) {
        return onboardingService.deleteDevice(serialNumber, deleteFromKepware);
    }

    /** Queries InfluxDB 3 telemetry rows directly by device serial number. */
    @GetMapping("/devices/{serialNumber}/telemetry")
    public List<Map<String, Object>> queryDeviceTelemetry(
            @PathVariable String serialNumber,
            @RequestParam(required = false) PublishMode mode,
            @RequestParam(defaultValue = "-15m") String range,
            @RequestParam(required = false) String start,
            @RequestParam(required = false) String stop,
            @RequestParam(defaultValue = "50") int limit) {
        return onboardingService.queryTelemetryBySerial(
                serialNumber, mode, range, parseInstant(start, "start"), parseInstant(stop, "stop"), limit);
    }

    /** Exports InfluxDB 3 telemetry rows for a device as UTF-8 CSV directly by serial number. */
    @GetMapping(value = "/devices/{serialNumber}/export/csv", produces = "text/csv;charset=UTF-8")
    public ResponseEntity<StreamingResponseBody> exportDeviceTelemetryCsv(
            @PathVariable String serialNumber,
            @RequestParam(required = false) PublishMode mode,
            @RequestParam(defaultValue = "-1h") String range,
            @RequestParam(required = false) String start,
            @RequestParam(required = false) String stop,
            @RequestParam(defaultValue = "10000") int limit,
            @RequestParam(required = false) List<String> tags) {
        List<Map<String, Object>> rows = CsvExportService.selectTags(onboardingService.queryTelemetryForExportBySerial(
                serialNumber, mode, range, parseInstant(start, "start"), parseInstant(stop, "stop"), limit), tags);

        String filename = csvExportService.buildFilename(serialNumber, null, mode, Instant.now());
        StreamingResponseBody body = outputStream -> {
            BufferedWriter writer = new BufferedWriter(new OutputStreamWriter(outputStream, StandardCharsets.UTF_8));
            csvExportService.writeCsv(rows, writer);
            writer.flush();
        };

        return ResponseEntity.ok()
                .contentType(TEXT_CSV_UTF8)
                .header(HttpHeaders.CONTENT_DISPOSITION,
                        ContentDisposition.attachment().filename(filename).build().toString())
                .header("X-Total-Rows", String.valueOf(rows.size()))
                .body(body);
    }

    @GetMapping("/templates")
    public List<DeviceTemplate> listTemplates() {
        return templateCatalog.listTemplates();
    }

    @PutMapping("/templates/{deviceType}")
    public DeviceTemplate upsertTemplate(
            @PathVariable String deviceType,
            @Valid @RequestBody DeviceTemplate template) {
        return templateCatalog.saveTemplate(deviceType, template);
    }

    private static Instant parseInstant(String raw, String paramName) {
        if (raw == null || raw.isBlank()) {
            return null;
        }
        try {
            return Instant.parse(raw.trim());
        } catch (DateTimeParseException e) {
            throw new IllegalArgumentException(
                    "Invalid ISO-8601 UTC timestamp for '" + paramName + "' (example: 2026-12-06T10:00:00Z)");
        }
    }
}
