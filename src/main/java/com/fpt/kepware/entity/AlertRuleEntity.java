package com.fpt.kepware.entity;

import java.time.Instant;

import com.fpt.kepware.dto.alert.AlertSeverity;
import com.fpt.kepware.dto.alert.RuleType;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.Index;
import jakarta.persistence.PrePersist;
import jakarta.persistence.PreUpdate;
import jakarta.persistence.Table;
import jakarta.persistence.UniqueConstraint;

/**
 * Persisted alert rule definition scoped to an asset (channelName + assetName).
 * Both STRUCTURED multi-condition rules and custom MVEL rules store their executable MVEL expression.
 */
@Entity
@Table(
        name = "alert_rules",
        uniqueConstraints = @UniqueConstraint(
                name = "uk_alert_rules_asset_name",
                columnNames = {"channel_name", "asset_name", "name"}
        ),
        indexes = {
                @Index(name = "idx_alert_rules_asset_enabled", columnList = "channel_name, asset_name, enabled")
        }
)
public class AlertRuleEntity {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(name = "name", nullable = false, length = 150)
    private String name;

    @Column(name = "description", length = 1000)
    private String description;

    @Column(name = "channel_name", nullable = false, length = 120)
    private String channelName;

    @Column(name = "asset_name", nullable = false, length = 120)
    private String assetName;

    @Enumerated(EnumType.STRING)
    @Column(name = "rule_type", nullable = false, length = 20)
    private RuleType ruleType;

    @Enumerated(EnumType.STRING)
    @Column(name = "severity", nullable = false, length = 20)
    private AlertSeverity severity;

    @Column(name = "condition_group_json", columnDefinition = "TEXT")
    private String conditionGroupJson;

    @Column(name = "mvel_expression", nullable = false, columnDefinition = "TEXT")
    private String mvelExpression;

    @Column(name = "referenced_signals_json", columnDefinition = "TEXT")
    private String referencedSignalsJson;

    @Column(name = "message_template", length = 1000)
    private String messageTemplate;

    @Column(name = "cooldown_seconds", nullable = false)
    private int cooldownSeconds;

    @Column(name = "auto_resolve", nullable = false)
    private boolean autoResolve = true;

    @Column(name = "enabled", nullable = false)
    private boolean enabled = true;

    @Column(name = "created_at", nullable = false, updatable = false)
    private Instant createdAt;

    @Column(name = "updated_at", nullable = false)
    private Instant updatedAt;

    @PrePersist
    void onCreate() {
        Instant now = Instant.now();
        if (this.createdAt == null) {
            this.createdAt = now;
        }
        this.updatedAt = now;
    }

    @PreUpdate
    void onUpdate() {
        this.updatedAt = Instant.now();
    }

    public Long getId() {
        return id;
    }

    public void setId(Long id) {
        this.id = id;
    }

    public String getName() {
        return name;
    }

    public void setName(String name) {
        this.name = name;
    }

    public String getDescription() {
        return description;
    }

    public void setDescription(String description) {
        this.description = description;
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

    public RuleType getRuleType() {
        return ruleType;
    }

    public void setRuleType(RuleType ruleType) {
        this.ruleType = ruleType;
    }

    public AlertSeverity getSeverity() {
        return severity;
    }

    public void setSeverity(AlertSeverity severity) {
        this.severity = severity;
    }

    public String getConditionGroupJson() {
        return conditionGroupJson;
    }

    public void setConditionGroupJson(String conditionGroupJson) {
        this.conditionGroupJson = conditionGroupJson;
    }

    public String getMvelExpression() {
        return mvelExpression;
    }

    public void setMvelExpression(String mvelExpression) {
        this.mvelExpression = mvelExpression;
    }

    public String getReferencedSignalsJson() {
        return referencedSignalsJson;
    }

    public void setReferencedSignalsJson(String referencedSignalsJson) {
        this.referencedSignalsJson = referencedSignalsJson;
    }

    public String getMessageTemplate() {
        return messageTemplate;
    }

    public void setMessageTemplate(String messageTemplate) {
        this.messageTemplate = messageTemplate;
    }

    public int getCooldownSeconds() {
        return cooldownSeconds;
    }

    public void setCooldownSeconds(int cooldownSeconds) {
        this.cooldownSeconds = cooldownSeconds;
    }

    public boolean isAutoResolve() {
        return autoResolve;
    }

    public void setAutoResolve(boolean autoResolve) {
        this.autoResolve = autoResolve;
    }

    public boolean isEnabled() {
        return enabled;
    }

    public void setEnabled(boolean enabled) {
        this.enabled = enabled;
    }

    public Instant getCreatedAt() {
        return createdAt;
    }

    public void setCreatedAt(Instant createdAt) {
        this.createdAt = createdAt;
    }

    public Instant getUpdatedAt() {
        return updatedAt;
    }

    public void setUpdatedAt(Instant updatedAt) {
        this.updatedAt = updatedAt;
    }
}
