package com.fpt.kepware.service.alert;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import com.fpt.kepware.dto.alert.AlertRule;
import com.fpt.kepware.dto.alert.AlertRuleCacheStatusResponse;
import com.fpt.kepware.dto.alert.AlertRuleRequest;
import com.fpt.kepware.dto.alert.AlertRuleResponse;
import com.fpt.kepware.dto.alert.AlertSeverity;
import com.fpt.kepware.dto.alert.ConditionGroup;
import com.fpt.kepware.dto.alert.RuleEvaluateRequest;
import com.fpt.kepware.dto.alert.RuleEvaluateResponse;
import com.fpt.kepware.dto.alert.RuleType;
import com.fpt.kepware.dto.alert.RuleValidateRequest;
import com.fpt.kepware.dto.alert.RuleValidateResponse;
import com.fpt.kepware.exception.AlertRuleException;
import com.fpt.kepware.service.DeviceSnapshotCache;
import com.fpt.kepware.service.KepwarePayloadParser.DeviceKey;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

/**
 * CRUD, validation, dry-run evaluation, and CSV cache reload service for asset alert rules.
 * Persists rule definitions to CSV files in the configured folder and caches rules in memory
 * via {@link CsvAlertRuleStore}.
 */
@Service
public class AlertRuleService {

    private static final Logger log = LoggerFactory.getLogger(AlertRuleService.class);

    private final CsvAlertRuleStore ruleStore;
    private final RuleExpressionBuilder expressionBuilder;
    private final MvelRuleEngine mvelRuleEngine;
    private final DeviceSnapshotCache snapshotCache;

    public AlertRuleService(
            CsvAlertRuleStore ruleStore,
            RuleExpressionBuilder expressionBuilder,
            MvelRuleEngine mvelRuleEngine,
            DeviceSnapshotCache snapshotCache) {
        this.ruleStore = ruleStore;
        this.expressionBuilder = expressionBuilder;
        this.mvelRuleEngine = mvelRuleEngine;
        this.snapshotCache = snapshotCache;
    }

    public AlertRuleResponse createRule(AlertRuleRequest request) {
        String channelName = request.channelName().trim();
        String assetName = request.assetName().trim();
        String ruleName = request.name().trim();

        ResolvedExpression resolved = resolveAndCompile(
                request.resolvedRuleType(), request.conditionGroup(), request.mvelExpression());

        AlertRule candidate = toCandidateRule(request, channelName, assetName, ruleName, resolved);
        AlertRule saved = ruleStore.create(candidate);

        log.atInfo()
                .addKeyValue("event", "alert_rule_created")
                .addKeyValue("ruleId", saved.id())
                .addKeyValue("ruleName", saved.name())
                .addKeyValue("asset", channelName + "." + assetName)
                .addKeyValue("ruleType", saved.ruleType())
                .addKeyValue("sourceFile", saved.sourceFile())
                .log("Alert rule created in CSV cache");

        return AlertRuleResponse.from(saved);
    }

    public AlertRuleResponse updateRule(Long id, AlertRuleRequest request) {
        String channelName = request.channelName().trim();
        String assetName = request.assetName().trim();
        String ruleName = request.name().trim();

        ResolvedExpression resolved = resolveAndCompile(
                request.resolvedRuleType(), request.conditionGroup(), request.mvelExpression());

        AlertRule candidate = toCandidateRule(request, channelName, assetName, ruleName, resolved);
        AlertRule saved = ruleStore.update(id, candidate, request.expectedUpdatedAt());

        log.atInfo()
                .addKeyValue("event", "alert_rule_updated")
                .addKeyValue("ruleId", saved.id())
                .addKeyValue("ruleName", saved.name())
                .addKeyValue("asset", channelName + "." + assetName)
                .addKeyValue("sourceFile", saved.sourceFile())
                .log("Alert rule updated in CSV cache");

        return AlertRuleResponse.from(saved);
    }

    public void deleteRule(Long id) {
        AlertRule existing = findRuleOrThrow(id);
        ruleStore.delete(id);

        log.atInfo()
                .addKeyValue("event", "alert_rule_deleted")
                .addKeyValue("ruleId", id)
                .addKeyValue("ruleName", existing.name())
                .addKeyValue("sourceFile", existing.sourceFile())
                .log("Alert rule deleted from CSV cache");
    }

    public AlertRuleResponse setRuleEnabled(Long id, boolean enabled) {
        return AlertRuleResponse.from(ruleStore.setEnabled(id, enabled));
    }

    public AlertRuleResponse getRule(Long id) {
        return AlertRuleResponse.from(findRuleOrThrow(id));
    }

    public List<AlertRuleResponse> listRules(
            String channelName, String assetName, Boolean enabled, AlertSeverity severity) {
        String channelFilter = channelName != null && !channelName.isBlank() ? channelName.trim() : null;
        String assetFilter = assetName != null && !assetName.isBlank() ? assetName.trim() : null;

        return ruleStore.findAll().stream()
                .filter(r -> channelFilter == null || channelFilter.equals(r.channelName()))
                .filter(r -> assetFilter == null || assetFilter.equals(r.assetName()))
                .filter(r -> enabled == null || r.enabled() == enabled)
                .filter(r -> severity == null || r.severity() == severity)
                .map(AlertRuleResponse::from)
                .toList();
    }

    public List<AlertRule> getEnabledRulesForAsset(String channelName, String assetName) {
        return ruleStore.findEnabledByAsset(channelName, assetName);
    }

    public AlertRuleCacheStatusResponse reloadRules() {
        return ruleStore.reload();
    }

    public AlertRuleCacheStatusResponse getCacheStatus() {
        return ruleStore.getStatus();
    }

    public RuleValidateResponse validateRule(RuleValidateRequest request) {
        if (request == null) {
            throw AlertRuleException.invalidCondition("Validation request body is required");
        }
        RuleType type = request.resolvedRuleType();
        ResolvedExpression resolved = resolveAndCompile(type, request.conditionGroup(), request.mvelExpression());
        return new RuleValidateResponse(true, type, resolved.mvelExpression(), resolved.referencedSignals());
    }

    public RuleEvaluateResponse evaluateRuleDryRun(Long id, RuleEvaluateRequest request) {
        AlertRule rule = findRuleOrThrow(id);
        Map<String, Object> signals;
        Map<String, Object> prevSignals = request != null && request.prevSignals() != null
                ? request.prevSignals()
                : Map.of();

        if (request != null && request.signals() != null && !request.signals().isEmpty()) {
            signals = request.signals();
        } else {
            DeviceKey key = new DeviceKey(rule.channelName(), rule.assetName());
            signals = snapshotCache.getSnapshot(key)
                    .map(DeviceSnapshotCache.Snapshot::tags)
                    .orElseThrow(() -> AlertRuleException.invalidCondition(
                            "No live telemetry snapshot found for " + key.fullName()
                                    + "; provide sample 'signals' in the request body"));
        }

        MvelRuleEngine.CompiledRule compiled = mvelRuleEngine.getOrCompile(rule.id(), rule.mvelExpression());
        Map<String, Object> metadata = Map.of(
                "channel", rule.channelName(),
                "asset", rule.assetName(),
                "device", rule.assetName(),
                "publishMode", "DRY_RUN",
                "timestamp", System.currentTimeMillis()
        );

        long startNanos = System.nanoTime();
        boolean matched = mvelRuleEngine.evaluate(compiled, signals, prevSignals, metadata);
        long elapsedMicros = Math.max(1L, (System.nanoTime() - startNanos) / 1_000L);

        String message = matched
                ? mvelRuleEngine.renderMessage(
                        rule.messageTemplate(), rule.name(), rule.channelName(), rule.assetName(), signals)
                : null;

        return new RuleEvaluateResponse(
                rule.id(),
                rule.name(),
                rule.mvelExpression(),
                matched,
                message,
                elapsedMicros,
                new LinkedHashMap<>(signals));
    }

    /**
     * Resolves a dynamic filter condition from either an ad-hoc MVEL expression,
     * a structured ConditionGroup, or a cached CSV alert rule ID.
     */
    public String resolveDynamicExpression(String expression, ConditionGroup conditionGroup, Long ruleId) {
        int provided = 0;
        if (expression != null && !expression.isBlank()) {
            provided++;
        }
        if (conditionGroup != null) {
            provided++;
        }
        if (ruleId != null) {
            provided++;
        }
        if (provided == 0) {
            throw AlertRuleException.invalidCondition(
                    "Provide one filter condition source: 'expression' (MVEL), 'conditionGroup', or 'ruleId'");
        }
        if (provided > 1) {
            throw AlertRuleException.invalidCondition(
                    "Provide only one filter condition source ('expression', 'conditionGroup', or 'ruleId')");
        }

        if (ruleId != null) {
            AlertRule rule = findRuleOrThrow(ruleId);
            return rule.mvelExpression();
        }
        if (conditionGroup != null) {
            return resolveAndCompile(RuleType.STRUCTURED, conditionGroup, null).mvelExpression();
        }
        return resolveAndCompile(RuleType.MVEL, null, expression).mvelExpression();
    }

    private AlertRule findRuleOrThrow(Long id) {
        return ruleStore.findById(id)
                .orElseThrow(() -> AlertRuleException.notFound("Alert rule not found with id=" + id));
    }

    private static AlertRule toCandidateRule(
            AlertRuleRequest request,
            String channelName,
            String assetName,
            String ruleName,
            ResolvedExpression resolved) {
        return new AlertRule(
                null,
                ruleName,
                request.description(),
                channelName,
                assetName,
                resolved.ruleType(),
                request.resolvedSeverity(),
                resolved.conditionGroup(),
                resolved.mvelExpression(),
                resolved.referencedSignals(),
                request.messageTemplate(),
                request.resolvedCooldownSeconds(),
                request.resolvedAutoResolve(),
                request.resolvedEnabled(),
                null,
                null,
                null);
    }

    private ResolvedExpression resolveAndCompile(
            RuleType type, ConditionGroup conditionGroup, String rawMvelExpression) {
        if (type == RuleType.STRUCTURED) {
            RuleExpressionBuilder.TranspiledExpression transpiled = expressionBuilder.build(conditionGroup);
            MvelRuleEngine.CompiledRule compiled = mvelRuleEngine.compile(transpiled.mvelExpression());
            return new ResolvedExpression(
                    type,
                    conditionGroup,
                    compiled.expression(),
                    transpiled.referencedSignals());
        }

        MvelRuleEngine.CompiledRule compiled = mvelRuleEngine.compile(rawMvelExpression);
        return new ResolvedExpression(type, null, compiled.expression(), compiled.referencedSignals());
    }

    private record ResolvedExpression(
            RuleType ruleType,
            ConditionGroup conditionGroup,
            String mvelExpression,
            Set<String> referencedSignals) {
    }
}
