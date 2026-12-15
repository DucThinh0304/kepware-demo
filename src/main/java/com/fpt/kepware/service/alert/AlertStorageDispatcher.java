package com.fpt.kepware.service.alert;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fpt.kepware.config.AlertProperties;
import com.fpt.kepware.dto.alert.AcknowledgeAlertRequest;
import com.fpt.kepware.dto.alert.AlertEventResponse;
import com.fpt.kepware.dto.alert.AlertRule;
import com.fpt.kepware.dto.alert.AlertSeverity;
import com.fpt.kepware.dto.alert.AlertStatus;
import com.fpt.kepware.entity.AlertEventEntity;
import com.fpt.kepware.entity.AlertOutboxEntity;
import com.fpt.kepware.exception.AlertRuleException;
import com.fpt.kepware.repository.AlertEventRepository;
import com.fpt.kepware.repository.AlertOutboxRepository;
import com.fpt.kepware.service.ExternalMqttBridgeService;
import com.fpt.kepware.service.alert.AlertDiskSpool.PendingAlertOp;
import com.fpt.kepware.service.alert.InfluxDbAlertStorageService.AlertPointPayload;

import jakarta.persistence.criteria.Predicate;

import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.PageRequest;
import org.springframework.data.domain.Sort;
import org.springframework.data.jpa.domain.Specification;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

/**
 * Dual-sink alert persistence dispatcher (PostgreSQL operational lifecycle + InfluxDB 3 time-series stream).
 * Each sink is independently toggleable via {@code alerts.storage.*} and fault-isolated.
 * Failed PostgreSQL writes spool to {@link AlertDiskSpool} and drain via {@code alert_outbox} on recovery.
 */
@Service
public class AlertStorageDispatcher {

    private static final Logger log = LoggerFactory.getLogger(AlertStorageDispatcher.class);
    private static final TypeReference<Map<String, Object>> MAP_TYPE = new TypeReference<>() {
    };
    private static final List<AlertStatus> ACTIVE_STATUSES = List.of(AlertStatus.OPEN, AlertStatus.ACKNOWLEDGED);
    private static final String OP_TRIGGER = "TRIGGER";
    private static final String OP_RESOLVE = "RESOLVE";
    private static final String STATUS_PENDING = "PENDING";
    private static final String STATUS_COMPLETED = "COMPLETED";

    private final AlertProperties alertProperties;
    private final AlertEventRepository alertEventRepository;
    private final InfluxDbAlertStorageService influxAlertStorage;
    private final ObjectMapper objectMapper;
    private final @Nullable AlertDiskSpool alertDiskSpool;
    private final @Nullable AlertOutboxRepository alertOutboxRepository;
    private final @Nullable ExternalMqttBridgeService externalMqttBridge;

    private final AtomicLong postgresWrites = new AtomicLong();
    private final AtomicLong postgresFailures = new AtomicLong();

    public AlertStorageDispatcher(
            AlertProperties alertProperties,
            AlertEventRepository alertEventRepository,
            InfluxDbAlertStorageService influxAlertStorage,
            ObjectMapper objectMapper) {
        this(alertProperties, alertEventRepository, influxAlertStorage, objectMapper, null, null, null);
    }

    public AlertStorageDispatcher(
            AlertProperties alertProperties,
            AlertEventRepository alertEventRepository,
            InfluxDbAlertStorageService influxAlertStorage,
            ObjectMapper objectMapper,
            @Nullable AlertDiskSpool alertDiskSpool,
            @Nullable AlertOutboxRepository alertOutboxRepository) {
        this(alertProperties, alertEventRepository, influxAlertStorage, objectMapper,
                alertDiskSpool, alertOutboxRepository, null);
    }

    @Autowired
    public AlertStorageDispatcher(
            AlertProperties alertProperties,
            AlertEventRepository alertEventRepository,
            InfluxDbAlertStorageService influxAlertStorage,
            ObjectMapper objectMapper,
            @Nullable AlertDiskSpool alertDiskSpool,
            @Nullable AlertOutboxRepository alertOutboxRepository,
            @Nullable ExternalMqttBridgeService externalMqttBridge) {
        this.alertProperties = alertProperties;
        this.alertEventRepository = alertEventRepository;
        this.influxAlertStorage = influxAlertStorage;
        this.objectMapper = objectMapper;
        this.alertDiskSpool = alertDiskSpool;
        this.alertOutboxRepository = alertOutboxRepository;
        this.externalMqttBridge = externalMqttBridge;
    }

    /**
     * Persists a newly triggered alert to PostgreSQL and/or InfluxDB 3 according to configuration.
     */
    public Long recordTriggeredAlert(
            AlertRule rule,
            String publishMode,
            String renderedMessage,
            Map<String, Object> signalSnapshot,
            Instant triggeredAt) {
        return recordTriggeredAlert(rule, publishMode, renderedMessage, signalSnapshot, triggeredAt, false, false);
    }

    /**
     * Persists a newly triggered alert. When {@code failOnError=true} (transactional ingestor path),
     * PostgreSQL failures propagate to roll back the batch and downstream Influx/MQTT side effects run
     * only after transaction commit.
     */
    public Long recordTriggeredAlert(
            AlertRule rule,
            String publishMode,
            String renderedMessage,
            Map<String, Object> signalSnapshot,
            Instant triggeredAt,
            boolean late,
            boolean failOnError) {
        String snapshotJson = serializeSnapshot(signalSnapshot);
        Long savedAlertId = null;
        Boolean lateColumn = failOnError ? Boolean.valueOf(late) : (late ? Boolean.TRUE : null);

        if (alertProperties.storage().postgresAlertsEnabled()) {
            if (failOnError) {
                if (alertEventRepository.existsByRuleIdAndChannelNameAndAssetNameAndTriggeredAt(
                        rule.id(), rule.channelName(), rule.assetName(), triggeredAt)) {
                    log.atWarn()
                            .addKeyValue("event", "postgres_alert_duplicate_skipped")
                            .addKeyValue("ruleId", rule.id())
                            .addKeyValue("asset", rule.channelName() + "." + rule.assetName())
                            .addKeyValue("triggeredAt", triggeredAt)
                            .log("Duplicate triggered alert ignored");
                    return null;
                }
                savedAlertId = persistTrigger(
                        rule.id(), rule.name(), rule.channelName(), rule.assetName(),
                        publishMode, rule.severity(), renderedMessage, rule.mvelExpression(),
                        snapshotJson, triggeredAt, lateColumn, true);
                postgresWrites.incrementAndGet();
            } else {
                try {
                    savedAlertId = persistTrigger(
                            rule.id(), rule.name(), rule.channelName(), rule.assetName(),
                            publishMode, rule.severity(), renderedMessage, rule.mvelExpression(),
                            snapshotJson, triggeredAt, lateColumn, false);
                    postgresWrites.incrementAndGet();
                } catch (DataIntegrityViolationException e) {
                    // Same rule + asset + event time already stored: a replay, not a new alert. Skip both sinks.
                    log.atWarn()
                            .addKeyValue("event", "postgres_alert_duplicate_skipped")
                            .addKeyValue("ruleId", rule.id())
                            .addKeyValue("asset", rule.channelName() + "." + rule.assetName())
                            .addKeyValue("triggeredAt", triggeredAt)
                            .log("Duplicate triggered alert ignored");
                    return null;
                } catch (Exception e) {
                    postgresFailures.incrementAndGet();
                    log.atError()
                            .addKeyValue("event", "postgres_alert_write_failed")
                            .addKeyValue("ruleId", rule.id())
                            .addKeyValue("error", e.getMessage())
                            .log("Failed to persist triggered alert to PostgreSQL; spooling for retry");
                    spoolOperation(new PendingAlertOp(
                            OP_TRIGGER, rule.id(), rule.name(), rule.channelName(), rule.assetName(),
                            publishMode, rule.severity(), renderedMessage, rule.mvelExpression(),
                            snapshotJson, triggeredAt, lateColumn));
                }
            }
        }

        Runnable postCommit = () -> {
            if (alertProperties.storage().influxdbAlertsEnabled()) {
                influxAlertStorage.writeAlert(new AlertPointPayload(
                        rule.id(),
                        rule.name(),
                        rule.channelName(),
                        rule.assetName(),
                        publishMode,
                        rule.severity(),
                        AlertStatus.OPEN,
                        renderedMessage,
                        rule.mvelExpression(),
                        snapshotJson,
                        triggeredAt));
            }
            forwardExternalAlert("ALERT_OPEN", rule, publishMode, renderedMessage, triggeredAt, late);
        };
        if (failOnError) {
            runAfterCommit(postCommit);
        } else {
            postCommit.run();
        }

        return savedAlertId;
    }

    /**
     * Auto-resolves active alert(s) for a rule when its MVEL condition returns to false.
     */
    public void recordResolvedAlert(
            AlertRule rule,
            String publishMode,
            Map<String, Object> signalSnapshot,
            Instant resolvedAt) {
        recordResolvedAlert(rule, publishMode, signalSnapshot, resolvedAt, false, false);
    }

    public void recordResolvedAlert(
            AlertRule rule,
            String publishMode,
            Map<String, Object> signalSnapshot,
            Instant resolvedAt,
            boolean late,
            boolean failOnError) {
        String snapshotJson = serializeSnapshot(signalSnapshot);
        String resolvedMessage = "Alert rule '" + rule.name() + "' auto-resolved on "
                + rule.channelName() + "." + rule.assetName();
        Boolean lateColumn = failOnError ? Boolean.valueOf(late) : (late ? Boolean.TRUE : null);

        if (alertProperties.storage().postgresAlertsEnabled()) {
            if (failOnError) {
                if (persistResolve(rule.id(), rule.channelName(), rule.assetName(), resolvedAt, late, true)) {
                    postgresWrites.incrementAndGet();
                }
            } else {
                try {
                    if (persistResolve(rule.id(), rule.channelName(), rule.assetName(), resolvedAt, late, false)) {
                        postgresWrites.incrementAndGet();
                    }
                } catch (Exception e) {
                    postgresFailures.incrementAndGet();
                    log.atError()
                            .addKeyValue("event", "postgres_alert_resolve_failed")
                            .addKeyValue("ruleId", rule.id())
                            .addKeyValue("error", e.getMessage())
                            .log("Failed to auto-resolve alert in PostgreSQL; spooling for retry");
                    spoolOperation(new PendingAlertOp(
                            OP_RESOLVE, rule.id(), rule.name(), rule.channelName(), rule.assetName(),
                            publishMode, rule.severity(), resolvedMessage, rule.mvelExpression(),
                            snapshotJson, resolvedAt, lateColumn));
                }
            }
        }

        Runnable postCommit = () -> {
            if (alertProperties.storage().influxdbAlertsEnabled()) {
                influxAlertStorage.writeAlert(new AlertPointPayload(
                        rule.id(),
                        rule.name(),
                        rule.channelName(),
                        rule.assetName(),
                        publishMode,
                        rule.severity(),
                        AlertStatus.RESOLVED,
                        resolvedMessage,
                        rule.mvelExpression(),
                        snapshotJson,
                        resolvedAt));
            }
            forwardExternalAlert("ALERT_RESOLVED", rule, publishMode, resolvedMessage, resolvedAt, late);
        };
        if (failOnError) {
            runAfterCommit(postCommit);
        } else {
            postCommit.run();
        }
    }

    private void forwardExternalAlert(
            String eventType, AlertRule rule, String publishMode, String message, Instant timestamp, boolean late) {
        if (externalMqttBridge == null || !externalMqttBridge.isEnabled()) {
            return;
        }
        try {
            externalMqttBridge.publishAlertEvent(eventType, rule, publishMode, message, timestamp, late);
        } catch (Exception e) {
            log.warn("External MQTT alert enqueue failed (local alert unaffected): {}", e.getMessage());
        }
    }

    private static void runAfterCommit(Runnable action) {
        if (TransactionSynchronizationManager.isSynchronizationActive()) {
            TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
                @Override
                public void afterCommit() {
                    action.run();
                }
            });
        } else {
            action.run();
        }
    }

    /**
     * Drains spooled disk alerts and pending {@code alert_outbox} rows into PostgreSQL.
     *
     * @return number of pending alert operations applied or retired during this pass
     */
    @Scheduled(fixedDelay = 5000)
    public int drainPendingAlerts() {
        if (!alertProperties.enabled() || !alertProperties.storage().postgresAlertsEnabled()) {
            return 0;
        }
        int drained = 0;

        if (alertDiskSpool != null) {
            List<PendingAlertOp> spooled = alertDiskSpool.readAll();
            if (!spooled.isEmpty()) {
                List<PendingAlertOp> remaining = new ArrayList<>();
                boolean dbDown = false;
                for (int i = 0; i < spooled.size(); i++) {
                    PendingAlertOp op = spooled.get(i);
                    if (dbDown) {
                        remaining.add(op);
                        continue;
                    }
                    try {
                        applyPendingOp(op);
                        postgresWrites.incrementAndGet();
                        drained++;
                    } catch (DataIntegrityViolationException dup) {
                        // Already stored in alert_events (idempotent key matched)
                        drained++;
                    } catch (Exception ex) {
                        // Try recording in alert_outbox if Postgres is reachable for outbox, else keep on disk
                        if (!enqueueToDbOutbox(op, ex.getMessage())) {
                            dbDown = true;
                            remaining.add(op);
                        } else {
                            drained++;
                        }
                    }
                }
                alertDiskSpool.replaceAll(remaining);
            }
        }

        if (alertOutboxRepository != null) {
            try {
                List<AlertOutboxEntity> pendingRows = alertOutboxRepository
                        .findByStatusAndNextRetryAtLessThanEqualOrderByIdAsc(STATUS_PENDING, Instant.now());
                for (AlertOutboxEntity row : pendingRows) {
                    try {
                        applyOutboxEntity(row);
                        row.setStatus(STATUS_COMPLETED);
                        alertOutboxRepository.save(row);
                        postgresWrites.incrementAndGet();
                        drained++;
                    } catch (DataIntegrityViolationException dup) {
                        row.setStatus(STATUS_COMPLETED);
                        alertOutboxRepository.save(row);
                        drained++;
                    } catch (Exception ex) {
                        int attempts = row.getAttempts() + 1;
                        row.setAttempts(attempts);
                        row.setLastError(ex.getMessage());
                        long delaySec = Math.min(60L, 5L * (1L << Math.min(4, attempts - 1)));
                        row.setNextRetryAt(Instant.now().plusSeconds(delaySec));
                        alertOutboxRepository.save(row);
                    }
                }
            } catch (Exception e) {
                log.debug("Skipping alert_outbox drain pass: {}", e.getMessage());
            }
        }

        return drained;
    }

    private void spoolOperation(PendingAlertOp op) {
        if (alertDiskSpool != null) {
            try {
                alertDiskSpool.append(op);
            } catch (Exception spoolErr) {
                log.error("Failed to append alert to disk spool: {}", spoolErr.getMessage());
            }
        }
    }

    private boolean enqueueToDbOutbox(PendingAlertOp op, String errorMessage) {
        if (alertOutboxRepository == null) {
            return false;
        }
        try {
            AlertOutboxEntity entity = new AlertOutboxEntity();
            entity.setOperationType(op.operationType());
            entity.setRuleId(op.ruleId());
            entity.setRuleName(op.ruleName());
            entity.setChannelName(op.channelName());
            entity.setAssetName(op.assetName());
            entity.setPublishMode(op.publishMode());
            entity.setSeverity(op.severity());
            entity.setMessage(op.message());
            entity.setMvelExpression(op.mvelExpression());
            entity.setSignalSnapshotJson(op.signalSnapshotJson());
            entity.setEventTimestamp(op.eventTimestamp());
            entity.setStatus(STATUS_PENDING);
            entity.setAttempts(1);
            entity.setLastError(errorMessage);
            entity.setCreatedAt(Instant.now());
            entity.setNextRetryAt(Instant.now().plusSeconds(5));
            entity.setLate(op.late());
            alertOutboxRepository.save(entity);
            return true;
        } catch (Exception ignored) {
            return false;
        }
    }

    private void applyPendingOp(PendingAlertOp op) {
        if (OP_RESOLVE.equals(op.operationType())) {
            persistResolve(op.ruleId(), op.channelName(), op.assetName(), op.eventTimestamp(),
                    Boolean.TRUE.equals(op.late()), false);
        } else {
            persistTrigger(op.ruleId(), op.ruleName(), op.channelName(), op.assetName(),
                    op.publishMode(), op.severity(), op.message(), op.mvelExpression(),
                    op.signalSnapshotJson(), op.eventTimestamp(), op.late(), false);
        }
    }

    private void applyOutboxEntity(AlertOutboxEntity row) {
        if (OP_RESOLVE.equals(row.getOperationType())) {
            persistResolve(row.getRuleId(), row.getChannelName(), row.getAssetName(), row.getEventTimestamp(),
                    Boolean.TRUE.equals(row.getLate()), false);
        } else {
            persistTrigger(row.getRuleId(), row.getRuleName(), row.getChannelName(), row.getAssetName(),
                    row.getPublishMode(), row.getSeverity(), row.getMessage(), row.getMvelExpression(),
                    row.getSignalSnapshotJson(), row.getEventTimestamp(), row.getLate(), false);
        }
    }

    private Long persistTrigger(
            Long ruleId,
            String ruleName,
            String channelName,
            String assetName,
            String publishMode,
            AlertSeverity severity,
            String renderedMessage,
            String mvelExpression,
            String snapshotJson,
            Instant triggeredAt,
            Boolean late,
            boolean flush) {
        AlertEventEntity entity = new AlertEventEntity();
        entity.setRuleId(ruleId);
        entity.setRuleName(ruleName);
        entity.setChannelName(channelName);
        entity.setAssetName(assetName);
        entity.setPublishMode(publishMode);
        entity.setSeverity(severity);
        entity.setStatus(AlertStatus.OPEN);
        entity.setMessage(renderedMessage);
        entity.setMvelExpression(mvelExpression);
        entity.setSignalSnapshotJson(snapshotJson);
        entity.setTriggeredAt(triggeredAt);
        entity.setLate(late);
        AlertEventEntity saved = flush ? alertEventRepository.saveAndFlush(entity) : alertEventRepository.save(entity);
        return saved.getId();
    }

    private boolean persistResolve(
            Long ruleId, String channelName, String assetName, Instant resolvedAt, boolean late, boolean flush) {
        List<AlertEventEntity> activeAlerts = alertEventRepository
                .findByRuleIdAndChannelNameAndAssetNameAndStatusInOrderByTriggeredAtDesc(
                        ruleId, channelName, assetName, ACTIVE_STATUSES);
        if (activeAlerts.isEmpty()) {
            return false;
        }
        for (AlertEventEntity alert : activeAlerts) {
            alert.setStatus(AlertStatus.RESOLVED);
            alert.setResolvedAt(resolvedAt);
            if (late && !Boolean.TRUE.equals(alert.getLate())) {
                alert.setLate(true);
            }
        }
        if (flush) {
            alertEventRepository.saveAllAndFlush(activeAlerts);
        } else {
            alertEventRepository.saveAll(activeAlerts);
        }
        return true;
    }

    @Transactional(readOnly = true)
    public Page<AlertEventResponse> queryPostgresAlerts(
            String channelName,
            String assetName,
            Long ruleId,
            AlertSeverity severity,
            AlertStatus status,
            Instant start,
            Instant stop,
            int page,
            int size) {
        int safePage = Math.max(0, page);
        int safeSize = Math.max(1, Math.min(size, 500));

        Specification<AlertEventEntity> spec = (root, query, cb) -> {
            List<Predicate> predicates = new ArrayList<>();
            if (channelName != null && !channelName.isBlank()) {
                predicates.add(cb.equal(root.get("channelName"), channelName.trim()));
            }
            if (assetName != null && !assetName.isBlank()) {
                predicates.add(cb.equal(root.get("assetName"), assetName.trim()));
            }
            if (ruleId != null) {
                predicates.add(cb.equal(root.get("ruleId"), ruleId));
            }
            if (severity != null) {
                predicates.add(cb.equal(root.get("severity"), severity));
            }
            if (status != null) {
                predicates.add(cb.equal(root.get("status"), status));
            }
            if (start != null) {
                predicates.add(cb.greaterThanOrEqualTo(root.get("triggeredAt"), start));
            }
            if (stop != null) {
                predicates.add(cb.lessThanOrEqualTo(root.get("triggeredAt"), stop));
            }
            return cb.and(predicates.toArray(Predicate[]::new));
        };

        PageRequest pageable = PageRequest.of(safePage, safeSize, Sort.by(Sort.Direction.DESC, "triggeredAt", "id"));
        return alertEventRepository.findAll(spec, pageable).map(this::toResponse);
    }

    @Transactional(readOnly = true)
    public AlertEventResponse getPostgresAlert(Long id) {
        AlertEventEntity entity = alertEventRepository.findById(id)
                .orElseThrow(() -> AlertRuleException.alertNotFound("Alert event not found with id=" + id));
        return toResponse(entity);
    }

    @Transactional
    public AlertEventResponse acknowledgeAlert(Long id, AcknowledgeAlertRequest request) {
        AlertEventEntity entity = alertEventRepository.findById(id)
                .orElseThrow(() -> AlertRuleException.alertNotFound("Alert event not found with id=" + id));
        if (entity.getStatus() == AlertStatus.RESOLVED) {
            throw AlertRuleException.conflict("Cannot acknowledge an already RESOLVED alert (id=" + id + ")");
        }
        entity.setStatus(AlertStatus.ACKNOWLEDGED);
        entity.setAcknowledgedAt(Instant.now());
        if (request != null) {
            entity.setAcknowledgedBy(request.acknowledgedBy());
            entity.setAcknowledgeNote(request.note());
        }
        return toResponse(alertEventRepository.save(entity));
    }

    @Transactional
    public AlertEventResponse resolveAlertManually(Long id) {
        AlertEventEntity entity = alertEventRepository.findById(id)
                .orElseThrow(() -> AlertRuleException.alertNotFound("Alert event not found with id=" + id));
        Instant now = Instant.now();
        entity.setStatus(AlertStatus.RESOLVED);
        entity.setResolvedAt(now);
        AlertEventEntity saved = alertEventRepository.save(entity);

        if (alertProperties.storage().influxdbAlertsEnabled()) {
            influxAlertStorage.writeAlert(new AlertPointPayload(
                    saved.getRuleId(),
                    saved.getRuleName(),
                    saved.getChannelName(),
                    saved.getAssetName(),
                    saved.getPublishMode(),
                    saved.getSeverity(),
                    AlertStatus.RESOLVED,
                    "Alert id=" + saved.getId() + " manually resolved",
                    saved.getMvelExpression(),
                    saved.getSignalSnapshotJson(),
                    now));
        }

        return toResponse(saved);
    }

    public List<Map<String, Object>> queryTimeSeriesAlerts(
            String channel,
            String device,
            Long ruleId,
            AlertSeverity severity,
            AlertStatus status,
            String range,
            Instant start,
            Instant stop,
            int limit) {
        return influxAlertStorage.queryAlerts(channel, device, ruleId, severity, status, range, start, stop, limit);
    }

    public List<Map<String, Object>> queryTimeSeriesAlertsForExport(
            String channel,
            String device,
            Long ruleId,
            AlertSeverity severity,
            AlertStatus status,
            String range,
            Instant start,
            Instant stop,
            int limit) {
        return influxAlertStorage.queryAlertsForExport(
                channel, device, ruleId, severity, status, range, start, stop, limit);
    }

    public List<Map<String, Object>> queryPostgresAlertsForExport(
            String channelName,
            String assetName,
            Long ruleId,
            AlertSeverity severity,
            AlertStatus status,
            Instant start,
            Instant stop,
            int limit) {
        Page<AlertEventResponse> page = queryPostgresAlerts(
                channelName, assetName, ruleId, severity, status, start, stop, 0, Math.min(limit, 500));
        return page.getContent().stream().map(alert -> {
            Map<String, Object> row = new LinkedHashMap<>();
            row.put("time", alert.triggeredAt() != null ? alert.triggeredAt().toString() : "");
            row.put("channel", alert.channelName());
            row.put("device", alert.assetName());
            row.put("publish_mode", alert.publishMode() != null ? alert.publishMode() : "");
            row.put("alert_id", alert.id());
            row.put("rule_id", alert.ruleId());
            row.put("rule_name", alert.ruleName());
            row.put("severity", alert.severity().name());
            row.put("status", alert.status().name());
            row.put("message", alert.message());
            row.put("mvel_expression", alert.mvelExpression());
            row.put("resolved_at", alert.resolvedAt() != null ? alert.resolvedAt().toString() : "");
            row.put("late", alert.late() != null ? alert.late() : false);
            return row;
        }).toList();
    }

    public boolean isPostgresAlertsEnabled() {
        return alertProperties.storage().postgresAlertsEnabled();
    }

    public boolean isInfluxAlertsActive() {
        return influxAlertStorage.isActive();
    }

    public String getInfluxAlertsTable() {
        return influxAlertStorage.getTable();
    }

    public long getPostgresWrites() {
        return postgresWrites.get();
    }

    public long getPostgresFailures() {
        return postgresFailures.get();
    }

    public long getInfluxWrites() {
        return influxAlertStorage.getAlertWrites();
    }

    public long getInfluxFailures() {
        return influxAlertStorage.getFailedWrites();
    }

    public long getOutboxPendingCount() {
        long diskCount = alertDiskSpool != null ? alertDiskSpool.pendingCount() : 0L;
        long dbCount = 0L;
        if (alertOutboxRepository != null) {
            try {
                dbCount = alertOutboxRepository.countByStatus(STATUS_PENDING);
            } catch (Exception ignored) {
                // Postgres unreachable
            }
        }
        return diskCount + dbCount;
    }

    private AlertEventResponse toResponse(AlertEventEntity entity) {
        return new AlertEventResponse(
                entity.getId(),
                entity.getRuleId(),
                entity.getRuleName(),
                entity.getChannelName(),
                entity.getAssetName(),
                entity.getPublishMode(),
                entity.getSeverity(),
                entity.getStatus(),
                entity.getMessage(),
                entity.getMvelExpression(),
                deserializeSnapshot(entity.getSignalSnapshotJson()),
                entity.getTriggeredAt(),
                entity.getAcknowledgedAt(),
                entity.getAcknowledgedBy(),
                entity.getAcknowledgeNote(),
                entity.getResolvedAt(),
                entity.getLate());
    }

    private String serializeSnapshot(Map<String, Object> snapshot) {
        if (snapshot == null || snapshot.isEmpty()) {
            return "{}";
        }
        try {
            return objectMapper.writeValueAsString(snapshot);
        } catch (JsonProcessingException e) {
            return "{}";
        }
    }

    private Map<String, Object> deserializeSnapshot(String json) {
        if (json == null || json.isBlank()) {
            return Map.of();
        }
        try {
            return Collections.unmodifiableMap(objectMapper.readValue(json, MAP_TYPE));
        } catch (JsonProcessingException e) {
            return Map.of();
        }
    }
}
