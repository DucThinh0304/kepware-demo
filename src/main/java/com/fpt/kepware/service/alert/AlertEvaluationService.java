package com.fpt.kepware.service.alert;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

import com.fpt.kepware.config.AlertProperties;
import com.fpt.kepware.dto.PublishMode;
import com.fpt.kepware.dto.alert.AlertStatus;
import com.fpt.kepware.entity.AlertEventEntity;
import com.fpt.kepware.entity.AlertRuleEntity;
import com.fpt.kepware.repository.AlertEventRepository;
import com.fpt.kepware.service.KepwarePayloadParser.DeviceKey;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Service;

/**
 * Evaluates enabled asset alert rules in real time against merged telemetry snapshots using MVEL,
 * with edge-triggered deduplication, optional cooldown re-alerting, and auto-resolution.
 */
@Service
public class AlertEvaluationService {

    private static final Logger log = LoggerFactory.getLogger(AlertEvaluationService.class);

    private record RuleAssetKey(Long ruleId, String channel, String asset) {
    }

    private static final class ActiveAlertState {
        private boolean firing;
        private Instant lastTriggeredAt;

        synchronized boolean shouldTrigger(Instant now, int cooldownSeconds) {
            if (!firing) {
                firing = true;
                lastTriggeredAt = now;
                return true;
            }
            if (cooldownSeconds > 0 && lastTriggeredAt != null
                    && Duration.between(lastTriggeredAt, now).getSeconds() >= cooldownSeconds) {
                lastTriggeredAt = now;
                return true;
            }
            return false;
        }

        synchronized boolean markResolvedIfFiring() {
            if (!firing) {
                return false;
            }
            firing = false;
            lastTriggeredAt = null;
            return true;
        }

        synchronized void hydrateFiring(Instant triggeredAt) {
            this.firing = true;
            if (this.lastTriggeredAt == null || (triggeredAt != null && triggeredAt.isAfter(this.lastTriggeredAt))) {
                this.lastTriggeredAt = triggeredAt;
            }
        }

        synchronized boolean isFiring() {
            return firing;
        }
    }

    private final AlertProperties alertProperties;
    private final AlertRuleService alertRuleService;
    private final MvelRuleEngine mvelRuleEngine;
    private final AlertStorageDispatcher storageDispatcher;
    private final AlertEventRepository alertEventRepository;

    private final ConcurrentHashMap<RuleAssetKey, ActiveAlertState> stateTracker = new ConcurrentHashMap<>();

    private final AtomicLong rulesEvaluated = new AtomicLong();
    private final AtomicLong alertsTriggered = new AtomicLong();
    private final AtomicLong alertsResolved = new AtomicLong();
    private final AtomicLong evaluationErrors = new AtomicLong();

    public AlertEvaluationService(
            AlertProperties alertProperties,
            AlertRuleService alertRuleService,
            MvelRuleEngine mvelRuleEngine,
            AlertStorageDispatcher storageDispatcher,
            AlertEventRepository alertEventRepository) {
        this.alertProperties = alertProperties;
        this.alertRuleService = alertRuleService;
        this.mvelRuleEngine = mvelRuleEngine;
        this.storageDispatcher = storageDispatcher;
        this.alertEventRepository = alertEventRepository;
    }

    /**
     * Hydrates active OPEN / ACKNOWLEDGED alert states from PostgreSQL on startup so restarts
     * do not immediately duplicate already-firing alerts.
     */
    @EventListener(ApplicationReadyEvent.class)
    public void hydrateActiveStatesOnStartup() {
        if (!alertProperties.enabled() || !alertProperties.storage().postgresAlertsEnabled()) {
            return;
        }
        try {
            List<AlertEventEntity> active = alertEventRepository.findByStatusIn(
                    List.of(AlertStatus.OPEN, AlertStatus.ACKNOWLEDGED));
            for (AlertEventEntity alert : active) {
                RuleAssetKey key = new RuleAssetKey(alert.getRuleId(), alert.getChannelName(), alert.getAssetName());
                stateTracker.computeIfAbsent(key, k -> new ActiveAlertState())
                        .hydrateFiring(alert.getTriggeredAt());
            }
            if (!active.isEmpty()) {
                log.info("Hydrated {} active alert states from PostgreSQL", active.size());
            }
        } catch (Exception e) {
            log.warn("Could not hydrate active alert states on startup: {}", e.getMessage());
        }
    }

    @EventListener
    public void onRuleChanged(AlertRuleChangedEvent event) {
        if (event.resetActiveState() && event.ruleId() != null) {
            clearStateForRule(event.ruleId());
        }
    }

    public void clearStateForRule(Long ruleId) {
        if (ruleId == null) {
            return;
        }
        stateTracker.keySet().removeIf(k -> ruleId.equals(k.ruleId()));
    }

    /**
     * Evaluates all enabled rules belonging to the given device against the latest snapshot.
     */
    public void evaluate(
            DeviceKey deviceKey,
            PublishMode mode,
            Map<String, Object> currentSnapshot,
            Map<String, Object> previousSnapshot,
            long timestampMs) {
        if (!alertProperties.enabled() || currentSnapshot == null || currentSnapshot.isEmpty()) {
            return;
        }

        List<AlertRuleEntity> rules = alertRuleService.getEnabledRulesForAsset(
                deviceKey.channel(), deviceKey.device());
        if (rules.isEmpty()) {
            return;
        }

        Instant eventTime = Instant.ofEpochMilli(timestampMs);
        String publishModeName = mode != null ? mode.name() : "UNKNOWN";
        Map<String, Object> metadata = Map.of(
                "channel", deviceKey.channel(),
                "asset", deviceKey.device(),
                "device", deviceKey.device(),
                "publishMode", publishModeName,
                "timestamp", timestampMs
        );

        for (AlertRuleEntity rule : rules) {
            evaluateSingleRule(rule, deviceKey, publishModeName, currentSnapshot, previousSnapshot, metadata, eventTime);
        }
    }

    private void evaluateSingleRule(
            AlertRuleEntity rule,
            DeviceKey deviceKey,
            String publishModeName,
            Map<String, Object> currentSnapshot,
            Map<String, Object> previousSnapshot,
            Map<String, Object> metadata,
            Instant eventTime) {
        try {
            rulesEvaluated.incrementAndGet();
            MvelRuleEngine.CompiledRule compiled = mvelRuleEngine.getOrCompile(rule.getId(), rule.getMvelExpression());
            boolean matched = mvelRuleEngine.evaluate(compiled, currentSnapshot, previousSnapshot, metadata);

            RuleAssetKey stateKey = new RuleAssetKey(rule.getId(), deviceKey.channel(), deviceKey.device());
            ActiveAlertState state = stateTracker.computeIfAbsent(stateKey, k -> new ActiveAlertState());

            if (matched) {
                if (state.shouldTrigger(eventTime, rule.getCooldownSeconds())) {
                    String renderedMessage = mvelRuleEngine.renderMessage(
                            rule.getMessageTemplate(),
                            rule.getName(),
                            deviceKey.channel(),
                            deviceKey.device(),
                            currentSnapshot);
                    storageDispatcher.recordTriggeredAlert(
                            rule, publishModeName, renderedMessage, currentSnapshot, eventTime);
                    alertsTriggered.incrementAndGet();
                    log.atWarn()
                            .addKeyValue("event", "alert_triggered")
                            .addKeyValue("ruleId", rule.getId())
                            .addKeyValue("ruleName", rule.getName())
                            .addKeyValue("severity", rule.getSeverity())
                            .addKeyValue("asset", deviceKey.fullName())
                            .log("Alert triggered: {}", renderedMessage);
                }
            } else if (rule.isAutoResolve()) {
                if (state.markResolvedIfFiring()) {
                    storageDispatcher.recordResolvedAlert(rule, publishModeName, currentSnapshot, eventTime);
                    alertsResolved.incrementAndGet();
                    log.atInfo()
                            .addKeyValue("event", "alert_resolved")
                            .addKeyValue("ruleId", rule.getId())
                            .addKeyValue("ruleName", rule.getName())
                            .addKeyValue("asset", deviceKey.fullName())
                            .log("Alert auto-resolved");
                }
            } else {
                // If autoResolve is disabled, reset edge latch so future breaches can fire again
                state.markResolvedIfFiring();
            }
        } catch (Exception e) {
            evaluationErrors.incrementAndGet();
            log.atError()
                    .addKeyValue("event", "alert_evaluation_error")
                    .addKeyValue("ruleId", rule.getId())
                    .addKeyValue("ruleName", rule.getName())
                    .addKeyValue("asset", deviceKey.fullName())
                    .addKeyValue("error", e.getMessage())
                    .log("Failed to evaluate alert rule");
        }
    }

    public boolean isEnabled() {
        return alertProperties.enabled();
    }

    public long getRulesEvaluated() {
        return rulesEvaluated.get();
    }

    public long getAlertsTriggered() {
        return alertsTriggered.get();
    }

    public long getAlertsResolved() {
        return alertsResolved.get();
    }

    public long getEvaluationErrors() {
        return evaluationErrors.get();
    }

    public long getActiveFiringCount() {
        return stateTracker.values().stream().filter(ActiveAlertState::isFiring).count();
    }
}
