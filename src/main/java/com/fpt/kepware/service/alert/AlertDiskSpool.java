package com.fpt.kepware.service.alert;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fpt.kepware.config.AlertProperties;
import com.fpt.kepware.dto.alert.AlertSeverity;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

/**
 * Append-only JSONL disk spool used when PostgreSQL itself is unreachable so alert triggers
 * and resolutions are never dropped. Drained back into PostgreSQL by {@link AlertStorageDispatcher}.
 */
@Component
public class AlertDiskSpool {

    private static final Logger log = LoggerFactory.getLogger(AlertDiskSpool.class);

    public record PendingAlertOp(
            String operationType,
            Long ruleId,
            String ruleName,
            String channelName,
            String assetName,
            String publishMode,
            AlertSeverity severity,
            String message,
            String mvelExpression,
            String signalSnapshotJson,
            Instant eventTimestamp,
            Boolean late
    ) {
        public PendingAlertOp(
                String operationType,
                Long ruleId,
                String ruleName,
                String channelName,
                String assetName,
                String publishMode,
                AlertSeverity severity,
                String message,
                String mvelExpression,
                String signalSnapshotJson,
                Instant eventTimestamp) {
            this(operationType, ruleId, ruleName, channelName, assetName, publishMode, severity,
                    message, mvelExpression, signalSnapshotJson, eventTimestamp, null);
        }
    }

    private final Path spoolFile;
    private final ObjectMapper objectMapper;

    @Autowired
    public AlertDiskSpool(AlertProperties alertProperties, ObjectMapper objectMapper) {
        this(Path.of(alertProperties.storage().postgresOutboxFile()), objectMapper);
    }

    public AlertDiskSpool(Path spoolFile, ObjectMapper objectMapper) {
        this.spoolFile = spoolFile;
        this.objectMapper = objectMapper;
    }

    public synchronized void append(PendingAlertOp op) {
        try {
            Path parent = spoolFile.toAbsolutePath().getParent();
            if (parent != null) {
                Files.createDirectories(parent);
            }
            String line = objectMapper.writeValueAsString(op) + System.lineSeparator();
            Files.writeString(spoolFile, line, StandardCharsets.UTF_8,
                    StandardOpenOption.CREATE, StandardOpenOption.APPEND);
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to write alert disk spool " + spoolFile, e);
        }
    }

    public synchronized List<PendingAlertOp> readAll() {
        if (!Files.exists(spoolFile)) {
            return List.of();
        }
        try {
            List<String> lines = Files.readAllLines(spoolFile, StandardCharsets.UTF_8);
            List<PendingAlertOp> ops = new ArrayList<>();
            for (String line : lines) {
                if (line == null || line.isBlank()) {
                    continue;
                }
                try {
                    ops.add(objectMapper.readValue(line, PendingAlertOp.class));
                } catch (Exception parseErr) {
                    log.warn("Skipping corrupt line in alert disk spool {}: {}", spoolFile, parseErr.getMessage());
                }
            }
            return ops;
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to read alert disk spool " + spoolFile, e);
        }
    }

    public synchronized void replaceAll(List<PendingAlertOp> remaining) {
        try {
            if (remaining == null || remaining.isEmpty()) {
                Files.deleteIfExists(spoolFile);
                return;
            }
            Path parent = spoolFile.toAbsolutePath().getParent();
            if (parent != null) {
                Files.createDirectories(parent);
            }
            Path tmp = spoolFile.resolveSibling(spoolFile.getFileName() + ".tmp");
            List<String> lines = new ArrayList<>(remaining.size());
            for (PendingAlertOp op : remaining) {
                lines.add(objectMapper.writeValueAsString(op));
            }
            Files.write(tmp, lines, StandardCharsets.UTF_8,
                    StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING);
            Files.move(tmp, spoolFile, StandardCopyOption.REPLACE_EXISTING);
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to rewrite alert disk spool " + spoolFile, e);
        }
    }

    public synchronized long pendingCount() {
        if (!Files.exists(spoolFile)) {
            return 0L;
        }
        try {
            return Files.readAllLines(spoolFile, StandardCharsets.UTF_8).stream()
                    .filter(line -> line != null && !line.isBlank())
                    .count();
        } catch (IOException e) {
            return 0L;
        }
    }

    public Path getPath() {
        return spoolFile;
    }
}
