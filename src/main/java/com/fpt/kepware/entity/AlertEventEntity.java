package com.fpt.kepware.entity;

import java.time.Instant;

import com.fpt.kepware.dto.alert.AlertSeverity;
import com.fpt.kepware.dto.alert.AlertStatus;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.Index;
import jakarta.persistence.Table;
import jakarta.persistence.UniqueConstraint;

/**
 * Operational alert event persisted in PostgreSQL to track alert lifecycle
 * (OPEN -> ACKNOWLEDGED -> RESOLVED).
 */
@Entity
@Table(
        name = "alert_events",
        indexes = {
                @Index(name = "idx_alert_events_asset_time", columnList = "channel_name, asset_name, triggered_at"),
                @Index(name = "idx_alert_events_rule_status", columnList = "rule_id, status"),
                @Index(name = "idx_alert_events_status_time", columnList = "status, triggered_at")
        },
        // triggered_at is the Kepware event time, so a replayed MQTT message maps to the same key.
        uniqueConstraints = @UniqueConstraint(
                name = "uq_alert_events_rule_asset_time",
                columnNames = {"rule_id", "channel_name", "asset_name", "triggered_at"})
)
public class AlertEventEntity {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(name = "rule_id", nullable = false)
    private Long ruleId;

    @Column(name = "rule_name", nullable = false, length = 150)
    private String ruleName;

    @Column(name = "channel_name", nullable = false, length = 120)
    private String channelName;

    @Column(name = "asset_name", nullable = false, length = 120)
    private String assetName;

    @Column(name = "publish_mode", length = 20)
    private String publishMode;

    @Enumerated(EnumType.STRING)
    @Column(name = "severity", nullable = false, length = 20)
    private AlertSeverity severity;

    @Enumerated(EnumType.STRING)
    @Column(name = "status", nullable = false, length = 20)
    private AlertStatus status;

    @Column(name = "message", nullable = false, columnDefinition = "TEXT")
    private String message;

    @Column(name = "mvel_expression", nullable = false, columnDefinition = "TEXT")
    private String mvelExpression;

    @Column(name = "signal_snapshot_json", columnDefinition = "TEXT")
    private String signalSnapshotJson;

    @Column(name = "triggered_at", nullable = false)
    private Instant triggeredAt;

    @Column(name = "acknowledged_at")
    private Instant acknowledgedAt;

    @Column(name = "acknowledged_by", length = 120)
    private String acknowledgedBy;

    @Column(name = "acknowledge_note", length = 1000)
    private String acknowledgeNote;

    @Column(name = "resolved_at")
    private Instant resolvedAt;

    @Column(name = "late")
    private Boolean late;

    public Long getId() {
        return id;
    }

    public void setId(Long id) {
        this.id = id;
    }

    public Long getRuleId() {
        return ruleId;
    }

    public void setRuleId(Long ruleId) {
        this.ruleId = ruleId;
    }

    public String getRuleName() {
        return ruleName;
    }

    public void setRuleName(String ruleName) {
        this.ruleName = ruleName;
    }

    public String getChannelName() {
        return channelName;
    }

    public void setChannelName(String channelName) {
        this.channelName = channelName;
    }

    public String getAssetName() {
        return assetName;
    }

    public void setAssetName(String assetName) {
        this.assetName = assetName;
    }

    public String getPublishMode() {
        return publishMode;
    }

    public void setPublishMode(String publishMode) {
        this.publishMode = publishMode;
    }

    public AlertSeverity getSeverity() {
        return severity;
    }

    public void setSeverity(AlertSeverity severity) {
        this.severity = severity;
    }

    public AlertStatus getStatus() {
        return status;
    }

    public void setStatus(AlertStatus status) {
        this.status = status;
    }

    public String getMessage() {
        return message;
    }

    public void setMessage(String message) {
        this.message = message;
    }

    public String getMvelExpression() {
        return mvelExpression;
    }

    public void setMvelExpression(String mvelExpression) {
        this.mvelExpression = mvelExpression;
    }

    public String getSignalSnapshotJson() {
        return signalSnapshotJson;
    }

    public void setSignalSnapshotJson(String signalSnapshotJson) {
        this.signalSnapshotJson = signalSnapshotJson;
    }

    public Instant getTriggeredAt() {
        return triggeredAt;
    }

    public void setTriggeredAt(Instant triggeredAt) {
        this.triggeredAt = triggeredAt;
    }

    public Instant getAcknowledgedAt() {
        return acknowledgedAt;
    }

    public void setAcknowledgedAt(Instant acknowledgedAt) {
        this.acknowledgedAt = acknowledgedAt;
    }

    public String getAcknowledgedBy() {
        return acknowledgedBy;
    }

    public void setAcknowledgedBy(String acknowledgedBy) {
        this.acknowledgedBy = acknowledgedBy;
    }

    public String getAcknowledgeNote() {
        return acknowledgeNote;
    }

    public void setAcknowledgeNote(String acknowledgeNote) {
        this.acknowledgeNote = acknowledgeNote;
    }

    public Instant getResolvedAt() {
        return resolvedAt;
    }

    public void setResolvedAt(Instant resolvedAt) {
        this.resolvedAt = resolvedAt;
    }

    public Boolean getLate() {
        return late;
    }

    public void setLate(Boolean late) {
        this.late = late;
    }
}
