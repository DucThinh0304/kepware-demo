package com.fpt.kepware.service;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import com.fpt.kepware.config.AlertProperties;
import com.fpt.kepware.config.DataLoggerProperties;
import com.fpt.kepware.config.InfluxDbProperties;
import com.fpt.kepware.config.TelemetryProperties;
import com.fpt.kepware.service.alert.AlertStorageDispatcher;
import com.influxdb.v3.client.InfluxDBClient;

import org.jspecify.annotations.Nullable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

/**
 * Provides inspection and replay support for dead-letter files ({@code telemetry.lp},
 * {@code alerts.lp}, {@code raw-mqtt.log}, and {@code alerts-outbox.jsonl}).
 */
@Service
public class DeadLetterService {

    private final Path telemetryLpPath;
    private final Path alertsLpPath;
    private final Path rawMqttLogPath;
    private final Path alertsDiskSpoolPath;
    private final Path unknownItemsPath;
    private final InfluxDbTelemetryService influxDbTelemetryService;
    private final AlertStorageDispatcher alertStorageDispatcher;

    public DeadLetterService(
            InfluxDbProperties influxDbProperties,
            TelemetryProperties telemetryProperties,
            AlertProperties alertProperties,
            InfluxDbTelemetryService influxDbTelemetryService,
            AlertStorageDispatcher alertStorageDispatcher) {
        this(influxDbProperties, telemetryProperties, alertProperties, null,
                influxDbTelemetryService, alertStorageDispatcher);
    }

    @Autowired
    public DeadLetterService(
            InfluxDbProperties influxDbProperties,
            TelemetryProperties telemetryProperties,
            AlertProperties alertProperties,
            @Nullable DataLoggerProperties dataLoggerProperties,
            InfluxDbTelemetryService influxDbTelemetryService,
            AlertStorageDispatcher alertStorageDispatcher) {
        String lp = influxDbProperties.deadLetterFile();
        this.telemetryLpPath = Path.of(lp != null && !lp.isBlank()
                ? lp
                : InfluxDbProperties.DEFAULT_DEAD_LETTER_FILE);
        this.alertsLpPath = Path.of(alertProperties.storage().influxDeadLetterFile());
        this.rawMqttLogPath = Path.of(telemetryProperties.resolvedRawDeadLetterFile());
        this.alertsDiskSpoolPath = Path.of(alertProperties.storage().postgresOutboxFile());
        this.unknownItemsPath = Path.of(dataLoggerProperties != null
                ? dataLoggerProperties.unknownItemDeadLetterFile()
                : DataLoggerProperties.DEFAULT_UNKNOWN_ITEM_DLQ);
        this.influxDbTelemetryService = influxDbTelemetryService;
        this.alertStorageDispatcher = alertStorageDispatcher;
    }

    public Map<String, Object> inspectStatus(int sampleLimit) {
        int safeLimit = Math.max(0, Math.min(sampleLimit, 200));
        Map<String, Object> status = new LinkedHashMap<>();
        status.put("telemetryLp", inspectFile(telemetryLpPath, safeLimit));
        status.put("alertsLp", inspectFile(alertsLpPath, safeLimit));
        status.put("rawMqttLog", inspectFile(rawMqttLogPath, safeLimit));
        status.put("alertsDiskSpool", inspectFile(alertsDiskSpoolPath, safeLimit));
        status.put("unknownItemsJsonl", inspectFile(unknownItemsPath, safeLimit));
        status.put("alertOutboxPending", alertStorageDispatcher.getOutboxPendingCount());
        return status;
    }

    public synchronized Map<String, Object> replayTelemetryLp() {
        LpReplayResult result = replayLpFile(telemetryLpPath, true);
        Map<String, Object> response = new LinkedHashMap<>();
        response.put("file", telemetryLpPath.toAbsolutePath().toString());
        response.put("replayed", result.replayed());
        response.put("failed", result.failed());
        response.put("remaining", result.remaining());
        response.put("errors", result.errors());
        return response;
    }

    public synchronized Map<String, Object> replayAlerts() {
        LpReplayResult lpResult = Files.exists(alertsLpPath) && influxDbTelemetryService.getClient() != null
                ? replayLpFile(alertsLpPath, false)
                : new LpReplayResult(0, 0, countLines(alertsLpPath), List.of());

        int postgresDrained = alertStorageDispatcher.drainPendingAlerts();

        Map<String, Object> response = new LinkedHashMap<>();
        response.put("influxReplayed", lpResult.replayed());
        response.put("influxFailed", lpResult.failed());
        response.put("influxRemaining", lpResult.remaining());
        response.put("postgresDrained", postgresDrained);
        response.put("postgresRemaining", alertStorageDispatcher.getOutboxPendingCount());
        response.put("errors", lpResult.errors());
        return response;
    }

    private LpReplayResult replayLpFile(Path file, boolean requireClient) {
        InfluxDBClient client = influxDbTelemetryService.getClient();
        if (client == null) {
            if (requireClient) {
                throw new IllegalStateException("InfluxDB 3 client is disabled or unavailable");
            }
            return new LpReplayResult(0, 0, countLines(file), List.of());
        }
        if (!Files.exists(file)) {
            return new LpReplayResult(0, 0, 0, List.of());
        }

        List<String> lines = readNonBlankLines(file);
        if (lines.isEmpty()) {
            deleteQuietly(file);
            return new LpReplayResult(0, 0, 0, List.of());
        }

        int replayed = 0;
        List<String> failedLines = new ArrayList<>();
        List<String> errors = new ArrayList<>();

        for (int i = 0; i < lines.size(); i++) {
            String line = lines.get(i);
            try {
                client.writeRecord(line);
                replayed++;
            } catch (Exception e) {
                failedLines.add(line);
                if (errors.size() < 20) {
                    errors.add("line " + (i + 1) + ": " + e.getMessage());
                }
            }
        }

        try {
            if (failedLines.isEmpty()) {
                Files.deleteIfExists(file);
            } else {
                Files.write(file, failedLines, StandardCharsets.UTF_8);
            }
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to update dead-letter file " + file, e);
        }

        return new LpReplayResult(replayed, failedLines.size(), failedLines.size(), List.copyOf(errors));
    }

    private static Map<String, Object> inspectFile(Path file, int sampleLimit) {
        Map<String, Object> info = new LinkedHashMap<>();
        info.put("path", file.toAbsolutePath().toString());
        boolean exists = Files.exists(file);
        info.put("exists", exists);
        if (!exists) {
            info.put("lineCount", 0);
            info.put("sampleLines", List.of());
            return info;
        }
        List<String> lines = readNonBlankLines(file);
        info.put("lineCount", lines.size());
        info.put("sampleLines", sampleLimit == 0 ? List.of() : lines.stream().limit(sampleLimit).toList());
        return info;
    }

    private static List<String> readNonBlankLines(Path file) {
        try {
            return Files.readAllLines(file, StandardCharsets.UTF_8).stream()
                    .filter(line -> line != null && !line.isBlank())
                    .toList();
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to read dead-letter file " + file, e);
        }
    }

    private static int countLines(Path file) {
        if (!Files.exists(file)) {
            return 0;
        }
        return readNonBlankLines(file).size();
    }

    private static void deleteQuietly(Path file) {
        try {
            Files.deleteIfExists(file);
        } catch (IOException ignored) {
            // ignored
        }
    }

    private record LpReplayResult(int replayed, int failed, int remaining, List<String> errors) {
    }
}
