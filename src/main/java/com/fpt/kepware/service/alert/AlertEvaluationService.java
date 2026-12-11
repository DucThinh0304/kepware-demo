package com.fpt.kepware.service.alert;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

import com.fpt.kepware.config.AlertProperties;
import com.fpt.kepware.dto.PublishMode;
import com.fpt.kepware.dto.alert.AlertRule;
import com.fpt.kepware.dto.alert.AlertStatus;
import com.fpt.kepware.entity.AlertEventEntity;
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
        private Instant lastEvaluatedAt;

        synchronized boolean isStale(Instant eventTime) {
            return lastEvaluatedAt != null && eventTime != null && eventTime.isBefore(lastEvaluatedAt);
        }

        synchronized void recordEvaluated(Instant eventTime) {
            if (eventTime != null && (lastEvaluatedAt == null || eventTime.isAfter(lastEvaluatedAt))) {
                lastEvaluatedAt = eventTime;
            }
        }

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
    private final AtomicLong skippedStaleEvaluations = new AtomicLong();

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
        evaluate(deviceKey, mode, currentSnapshot, previousSnapshot, timestampMs, Set.of());
    }

    /**
     * @param badQualityTags tags currently reported bad by the source; while any exist, a non-matching
     *                       result is "unknown", so firing alerts are held instead of auto-resolved.
     */
    public void evaluate(
            DeviceKey deviceKey,
            PublishMode mode,
            Map<String, Object> currentSnapshot,
            Map<String, Object> previousSnapshot,
            long timestampMs,
            Set<String> badQualityTags) {
        if (!alertProperties.enabled() || currentSnapshot == null || currentSnapshot.isEmpty()) {
            return;
        }

        List<AlertRule> rules = alertRuleService.getEnabledRulesForAsset(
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

        for (AlertRule rule : rules) {
            evaluateSingleRule(rule, deviceKey, publishModeName, currentSnapshot, previousSnapshot, metadata, eventTime,
                    !badQualityTags.isEmpty());
        }
    }

    private void evaluateSingleRule(
            AlertRule rule,
            DeviceKey deviceKey,
            String publishModeName,
            Map<String, Object> currentSnapshot,
            Map<String, Object> previousSnapshot,
            Map<String, Object> metadata,
            Instant eventTime,
            boolean hasBadQualityTags) {
        try {
            rulesEvaluated.incrementAndGet();
            MvelRuleEngine.CompiledRule compiled = mvelRuleEngine.getOrCompile(rule.id(), rule.mvelExpression());
            boolean matched = mvelRuleEngine.evaluate(compiled, currentSnapshot, previousSnapshot, metadata);

            RuleAssetKey stateKey = new RuleAssetKey(rule.id(), deviceKey.channel(), deviceKey.device());
            ActiveAlertState state = stateTracker.computeIfAbsent(stateKey, k -> new ActiveAlertState());
            if (state.isStale(eventTime)) {
                skippedStaleEvaluations.incrementAndGet();
                log.debug("Skipping stale alert evaluation for rule {} on {} (eventTime={})",
                        rule.id(), deviceKey.fullName(), eventTime);
                return;
            }
            state.recordEvaluated(eventTime);

            if (matched) {
                if (state.shouldTrigger(eventTime, rule.cooldownSeconds())) {
                    String renderedMessage = mvelRuleEngine.renderMessage(
                            rule.messageTemplate(),
                            rule.name(),
                            deviceKey.channel(),
                            deviceKey.device(),
                            currentSnapshot);
                    storageDispatcher.recordTriggeredAlert(
                            rule, publishModeName, renderedMessage, currentSnapshot, eventTime);
                    alertsTriggered.incrementAndGet();
                    log.atWarn()
                            .addKeyValue("event", "alert_triggered")
                            .addKeyValue("ruleId", rule.id())
                            .addKeyValue("ruleName", rule.name())
                            .addKeyValue("severity", rule.severity())
                            .addKeyValue("asset", deviceKey.fullName())
                            .log("Alert triggered: {}", renderedMessage);
                }
            } else if (hasBadQualityTags) {
                // shortcut: holds every rule of the device, not only rules reading the bad tag; narrow it if
                // devices often run with one failed sensor.
                log.debug("Holding alert state for rule {} on {}: bad-quality tags present", rule.id(), deviceKey.fullName());
            } else if (rule.autoResolve()) {
                if (state.markResolvedIfFiring()) {
                    storageDispatcher.recordResolvedAlert(rule, publishModeName, currentSnapshot, eventTime);
                    alertsResolved.incrementAndGet();
                    log.atInfo()
                            .addKeyValue("event", "alert_resolved")
                            .addKeyValue("ruleId", rule.id())
                            .addKeyValue("ruleName", rule.name())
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
                    .addKeyValue("ruleId", rule.id())
                    .addKeyValue("ruleName", rule.name())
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

    public long getSkippedStaleEvaluations() {
        return skippedStaleEvaluations.get();
    }

    public long getActiveFiringCount() {
        return stateTracker.values().stream().filter(ActiveAlertState::isFiring).count();
    }
}
