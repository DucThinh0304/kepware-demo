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
import com.fpt.kepware.exception.AlertRuleException;
import com.fpt.kepware.repository.AlertEventRepository;
import com.fpt.kepware.service.alert.InfluxDbAlertStorageService.AlertPointPayload;

import jakarta.persistence.criteria.Predicate;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.PageRequest;
import org.springframework.data.domain.Sort;
import org.springframework.data.jpa.domain.Specification;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/**
 * Dual-sink alert persistence dispatcher (PostgreSQL operational lifecycle + InfluxDB 3 time-series stream).
 * Each sink is independently toggleable via {@code alerts.storage.*} and fault-isolated.
 */
@Service
public class AlertStorageDispatcher {

    private static final Logger log = LoggerFactory.getLogger(AlertStorageDispatcher.class);
    private static final TypeReference<Map<String, Object>> MAP_TYPE = new TypeReference<>() {
    };
    private static final List<AlertStatus> ACTIVE_STATUSES = List.of(AlertStatus.OPEN, AlertStatus.ACKNOWLEDGED);

    private final AlertProperties alertProperties;
    private final AlertEventRepository alertEventRepository;
    private final InfluxDbAlertStorageService influxAlertStorage;
    private final ObjectMapper objectMapper;

    private final AtomicLong postgresWrites = new AtomicLong();
    private final AtomicLong postgresFailures = new AtomicLong();

    public AlertStorageDispatcher(
            AlertProperties alertProperties,
            AlertEventRepository alertEventRepository,
            InfluxDbAlertStorageService influxAlertStorage,
            ObjectMapper objectMapper) {
        this.alertProperties = alertProperties;
        this.alertEventRepository = alertEventRepository;
        this.influxAlertStorage = influxAlertStorage;
        this.objectMapper = objectMapper;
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
        String snapshotJson = serializeSnapshot(signalSnapshot);
        Long savedAlertId = null;

        if (alertProperties.storage().postgresAlertsEnabled()) {
            try {
                AlertEventEntity entity = new AlertEventEntity();
                entity.setRuleId(rule.id());
                entity.setRuleName(rule.name());
                entity.setChannelName(rule.channelName());
                entity.setAssetName(rule.assetName());
                entity.setPublishMode(publishMode);
                entity.setSeverity(rule.severity());
                entity.setStatus(AlertStatus.OPEN);
                entity.setMessage(renderedMessage);
                entity.setMvelExpression(rule.mvelExpression());
                entity.setSignalSnapshotJson(snapshotJson);
                entity.setTriggeredAt(triggeredAt);

                AlertEventEntity saved = alertEventRepository.save(entity);
                savedAlertId = saved.getId();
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
                        .log("Failed to persist triggered alert to PostgreSQL");
            }
        }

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
        String snapshotJson = serializeSnapshot(signalSnapshot);
        String resolvedMessage = "Alert rule '" + rule.name() + "' auto-resolved on "
                + rule.channelName() + "." + rule.assetName();

        if (alertProperties.storage().postgresAlertsEnabled()) {
            try {
                List<AlertEventEntity> activeAlerts = alertEventRepository
                        .findByRuleIdAndChannelNameAndAssetNameAndStatusInOrderByTriggeredAtDesc(
                                rule.id(), rule.channelName(), rule.assetName(), ACTIVE_STATUSES);
                if (!activeAlerts.isEmpty()) {
                    for (AlertEventEntity alert : activeAlerts) {
                        alert.setStatus(AlertStatus.RESOLVED);
                        alert.setResolvedAt(resolvedAt);
                    }
                    alertEventRepository.saveAll(activeAlerts);
                    postgresWrites.incrementAndGet();
                }
            } catch (Exception e) {
                postgresFailures.incrementAndGet();
                log.atError()
                        .addKeyValue("event", "postgres_alert_resolve_failed")
                        .addKeyValue("ruleId", rule.id())
                        .addKeyValue("error", e.getMessage())
                        .log("Failed to auto-resolve alert in PostgreSQL");
            }
        }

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
                entity.getResolvedAt());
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
