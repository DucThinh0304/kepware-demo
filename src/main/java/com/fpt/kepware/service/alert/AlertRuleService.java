package com.fpt.kepware.service.alert;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fpt.kepware.config.CacheConfig;
import com.fpt.kepware.dto.alert.AlertRuleRequest;
import com.fpt.kepware.dto.alert.AlertRuleResponse;
import com.fpt.kepware.dto.alert.AlertSeverity;
import com.fpt.kepware.dto.alert.ConditionGroup;
import com.fpt.kepware.dto.alert.RuleEvaluateRequest;
import com.fpt.kepware.dto.alert.RuleEvaluateResponse;
import com.fpt.kepware.dto.alert.RuleType;
import com.fpt.kepware.dto.alert.RuleValidateRequest;
import com.fpt.kepware.dto.alert.RuleValidateResponse;
import com.fpt.kepware.entity.AlertRuleEntity;
import com.fpt.kepware.exception.AlertRuleException;
import com.fpt.kepware.repository.AlertRuleRepository;
import com.fpt.kepware.service.DeviceSnapshotCache;
import com.fpt.kepware.service.KepwarePayloadParser.DeviceKey;

import jakarta.persistence.criteria.Predicate;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.cache.annotation.CacheEvict;
import org.springframework.cache.annotation.Cacheable;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.data.domain.Sort;
import org.springframework.data.jpa.domain.Specification;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/**
 * CRUD, validation, compilation, and dry-run evaluation service for asset alert rules.
 * Persists rule definitions to PostgreSQL and caches enabled rules per asset in Caffeine.
 */
@Service
public class AlertRuleService {

    private static final Logger log = LoggerFactory.getLogger(AlertRuleService.class);
    private static final TypeReference<List<String>> STRING_LIST_TYPE = new TypeReference<>() {
    };

    private final AlertRuleRepository ruleRepository;
    private final RuleExpressionBuilder expressionBuilder;
    private final MvelRuleEngine mvelRuleEngine;
    private final DeviceSnapshotCache snapshotCache;
    private final ObjectMapper objectMapper;
    private final ApplicationEventPublisher eventPublisher;

    public AlertRuleService(
            AlertRuleRepository ruleRepository,
            RuleExpressionBuilder expressionBuilder,
            MvelRuleEngine mvelRuleEngine,
            DeviceSnapshotCache snapshotCache,
            ObjectMapper objectMapper,
            ApplicationEventPublisher eventPublisher) {
        this.ruleRepository = ruleRepository;
        this.expressionBuilder = expressionBuilder;
        this.mvelRuleEngine = mvelRuleEngine;
        this.snapshotCache = snapshotCache;
        this.objectMapper = objectMapper;
        this.eventPublisher = eventPublisher;
    }

    @Transactional
    @CacheEvict(cacheNames = CacheConfig.ALERT_RULES, allEntries = true)
    public AlertRuleResponse createRule(AlertRuleRequest request) {
        String channelName = request.channelName().trim();
        String assetName = request.assetName().trim();
        String ruleName = request.name().trim();

        if (ruleRepository.existsByChannelNameAndAssetNameAndNameIgnoreCase(channelName, assetName, ruleName)) {
            throw AlertRuleException.conflict(
                    "Alert rule '" + ruleName + "' already exists for asset " + channelName + "." + assetName);
        }

        ResolvedExpression resolved = resolveAndCompile(
                request.resolvedRuleType(), request.conditionGroup(), request.mvelExpression());

        AlertRuleEntity entity = new AlertRuleEntity();
        applyRequest(entity, request, channelName, assetName, ruleName, resolved);

        AlertRuleEntity saved = ruleRepository.save(entity);
        mvelRuleEngine.getOrCompile(saved.getId(), saved.getMvelExpression());
        eventPublisher.publishEvent(new AlertRuleChangedEvent(saved.getId(), false));

        log.atInfo()
                .addKeyValue("event", "alert_rule_created")
                .addKeyValue("ruleId", saved.getId())
                .addKeyValue("ruleName", saved.getName())
                .addKeyValue("asset", channelName + "." + assetName)
                .addKeyValue("ruleType", saved.getRuleType())
                .log("Alert rule created");

        return toResponse(saved);
    }

    @Transactional
    @CacheEvict(cacheNames = CacheConfig.ALERT_RULES, allEntries = true)
    public AlertRuleResponse updateRule(Long id, AlertRuleRequest request) {
        AlertRuleEntity entity = findEntityOrThrow(id);
        String channelName = request.channelName().trim();
        String assetName = request.assetName().trim();
        String ruleName = request.name().trim();

        if (ruleRepository.existsByChannelNameAndAssetNameAndNameIgnoreCaseAndIdNot(
                channelName, assetName, ruleName, id)) {
            throw AlertRuleException.conflict(
                    "Alert rule '" + ruleName + "' already exists for asset " + channelName + "." + assetName);
        }

        ResolvedExpression resolved = resolveAndCompile(
                request.resolvedRuleType(), request.conditionGroup(), request.mvelExpression());

        applyRequest(entity, request, channelName, assetName, ruleName, resolved);

        AlertRuleEntity saved = ruleRepository.save(entity);
        mvelRuleEngine.evictRule(saved.getId());
        mvelRuleEngine.getOrCompile(saved.getId(), saved.getMvelExpression());
        eventPublisher.publishEvent(new AlertRuleChangedEvent(saved.getId(), true));

        log.atInfo()
                .addKeyValue("event", "alert_rule_updated")
                .addKeyValue("ruleId", saved.getId())
                .addKeyValue("ruleName", saved.getName())
                .addKeyValue("asset", channelName + "." + assetName)
                .log("Alert rule updated");

        return toResponse(saved);
    }

    @Transactional
    @CacheEvict(cacheNames = CacheConfig.ALERT_RULES, allEntries = true)
    public void deleteRule(Long id) {
        AlertRuleEntity entity = findEntityOrThrow(id);
        ruleRepository.delete(entity);
        mvelRuleEngine.evictRule(id);
        eventPublisher.publishEvent(new AlertRuleChangedEvent(id, true));

        log.atInfo()
                .addKeyValue("event", "alert_rule_deleted")
                .addKeyValue("ruleId", id)
                .addKeyValue("ruleName", entity.getName())
                .log("Alert rule deleted");
    }

    @Transactional
    @CacheEvict(cacheNames = CacheConfig.ALERT_RULES, allEntries = true)
    public AlertRuleResponse setRuleEnabled(Long id, boolean enabled) {
        AlertRuleEntity entity = findEntityOrThrow(id);
        entity.setEnabled(enabled);
        AlertRuleEntity saved = ruleRepository.save(entity);
        if (!enabled) {
            eventPublisher.publishEvent(new AlertRuleChangedEvent(id, true));
        }
        return toResponse(saved);
    }

    @Transactional(readOnly = true)
    public AlertRuleResponse getRule(Long id) {
        return toResponse(findEntityOrThrow(id));
    }

    @Transactional(readOnly = true)
    public List<AlertRuleResponse> listRules(
            String channelName, String assetName, Boolean enabled, AlertSeverity severity) {
        Specification<AlertRuleEntity> spec = (root, query, cb) -> {
            List<Predicate> predicates = new ArrayList<>();
            if (channelName != null && !channelName.isBlank()) {
                predicates.add(cb.equal(root.get("channelName"), channelName.trim()));
            }
            if (assetName != null && !assetName.isBlank()) {
                predicates.add(cb.equal(root.get("assetName"), assetName.trim()));
            }
            if (enabled != null) {
                predicates.add(cb.equal(root.get("enabled"), enabled));
            }
            if (severity != null) {
                predicates.add(cb.equal(root.get("severity"), severity));
            }
            return cb.and(predicates.toArray(Predicate[]::new));
        };

        return ruleRepository.findAll(spec, Sort.by(Sort.Direction.ASC, "id")).stream()
                .map(this::toResponse)
                .toList();
    }

    @Transactional(readOnly = true)
    @Cacheable(cacheNames = CacheConfig.ALERT_RULES, key = "#channelName + '::' + #assetName")
    public List<AlertRuleEntity> getEnabledRulesForAsset(String channelName, String assetName) {
        return ruleRepository.findByChannelNameAndAssetNameAndEnabledTrueOrderByIdAsc(channelName, assetName);
    }

    public RuleValidateResponse validateRule(RuleValidateRequest request) {
        if (request == null) {
            throw AlertRuleException.invalidCondition("Validation request body is required");
        }
        RuleType type = request.resolvedRuleType();
        ResolvedExpression resolved = resolveAndCompile(type, request.conditionGroup(), request.mvelExpression());
        return new RuleValidateResponse(true, type, resolved.mvelExpression(), resolved.referencedSignals());
    }

    @Transactional(readOnly = true)
    public RuleEvaluateResponse evaluateRuleDryRun(Long id, RuleEvaluateRequest request) {
        AlertRuleEntity rule = findEntityOrThrow(id);
        Map<String, Object> signals;
        Map<String, Object> prevSignals = request != null && request.prevSignals() != null
                ? request.prevSignals()
                : Map.of();

        if (request != null && request.signals() != null && !request.signals().isEmpty()) {
            signals = request.signals();
        } else {
            DeviceKey key = new DeviceKey(rule.getChannelName(), rule.getAssetName());
            signals = snapshotCache.getSnapshot(key)
                    .map(DeviceSnapshotCache.Snapshot::tags)
                    .orElseThrow(() -> AlertRuleException.invalidCondition(
                            "No live telemetry snapshot found for " + key.fullName()
                                    + "; provide sample 'signals' in the request body"));
        }

        MvelRuleEngine.CompiledRule compiled = mvelRuleEngine.getOrCompile(rule.getId(), rule.getMvelExpression());
        Map<String, Object> metadata = Map.of(
                "channel", rule.getChannelName(),
                "asset", rule.getAssetName(),
                "device", rule.getAssetName(),
                "publishMode", "DRY_RUN",
                "timestamp", System.currentTimeMillis()
        );

        long startNanos = System.nanoTime();
        boolean matched = mvelRuleEngine.evaluate(compiled, signals, prevSignals, metadata);
        long elapsedMicros = Math.max(1L, (System.nanoTime() - startNanos) / 1_000L);

        String message = matched
                ? mvelRuleEngine.renderMessage(
                        rule.getMessageTemplate(), rule.getName(), rule.getChannelName(), rule.getAssetName(), signals)
                : null;

        return new RuleEvaluateResponse(
                rule.getId(),
                rule.getName(),
                rule.getMvelExpression(),
                matched,
                message,
                elapsedMicros,
                new LinkedHashMap<>(signals));
    }

    /**
     * Resolves a dynamic filter condition from either an ad-hoc MVEL expression,
     * a structured ConditionGroup, or a persisted alert rule ID.
     */
    @Transactional(readOnly = true)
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
            AlertRuleEntity rule = findEntityOrThrow(ruleId);
            return rule.getMvelExpression();
        }
        if (conditionGroup != null) {
            return resolveAndCompile(RuleType.STRUCTURED, conditionGroup, null).mvelExpression();
        }
        return resolveAndCompile(RuleType.MVEL, null, expression).mvelExpression();
    }

    private AlertRuleEntity findEntityOrThrow(Long id) {
        return ruleRepository.findById(id)
                .orElseThrow(() -> AlertRuleException.notFound("Alert rule not found with id=" + id));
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

    private void applyRequest(
            AlertRuleEntity entity,
            AlertRuleRequest request,
            String channelName,
            String assetName,
            String ruleName,
            ResolvedExpression resolved) {
        entity.setName(ruleName);
        entity.setDescription(request.description());
        entity.setChannelName(channelName);
        entity.setAssetName(assetName);
        entity.setRuleType(resolved.ruleType());
        entity.setSeverity(request.resolvedSeverity());
        entity.setConditionGroupJson(writeJsonOrNull(resolved.conditionGroup()));
        entity.setMvelExpression(resolved.mvelExpression());
        entity.setReferencedSignalsJson(writeJsonOrNull(new ArrayList<>(resolved.referencedSignals())));
        entity.setMessageTemplate(request.messageTemplate());
        entity.setCooldownSeconds(request.resolvedCooldownSeconds());
        entity.setAutoResolve(request.resolvedAutoResolve());
        entity.setEnabled(request.resolvedEnabled());
    }

    private AlertRuleResponse toResponse(AlertRuleEntity entity) {
        ConditionGroup group = readConditionGroup(entity.getConditionGroupJson());
        Set<String> signals = readReferencedSignals(entity.getReferencedSignalsJson());
        return new AlertRuleResponse(
                entity.getId(),
                entity.getName(),
                entity.getDescription(),
                entity.getChannelName(),
                entity.getAssetName(),
                entity.getRuleType(),
                entity.getSeverity(),
                group,
                entity.getMvelExpression(),
                signals,
                entity.getMessageTemplate(),
                entity.getCooldownSeconds(),
                entity.isAutoResolve(),
                entity.isEnabled(),
                entity.getCreatedAt(),
                entity.getUpdatedAt());
    }

    private String writeJsonOrNull(Object value) {
        if (value == null) {
            return null;
        }
        try {
            return objectMapper.writeValueAsString(value);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Failed to serialize alert rule field to JSON", e);
        }
    }

    private ConditionGroup readConditionGroup(String json) {
        if (json == null || json.isBlank()) {
            return null;
        }
        try {
            return objectMapper.readValue(json, ConditionGroup.class);
        } catch (JsonProcessingException e) {
            log.warn("Failed to deserialize conditionGroupJson: {}", e.getMessage());
            return null;
        }
    }

    private Set<String> readReferencedSignals(String json) {
        if (json == null || json.isBlank()) {
            return Set.of();
        }
        try {
            List<String> list = objectMapper.readValue(json, STRING_LIST_TYPE);
            return Collections.unmodifiableSet(new LinkedHashSet<>(list));
        } catch (JsonProcessingException e) {
            log.warn("Failed to deserialize referencedSignalsJson: {}", e.getMessage());
            return Set.of();
        }
    }

    private record ResolvedExpression(
            RuleType ruleType,
            ConditionGroup conditionGroup,
            String mvelExpression,
            Set<String> referencedSignals) {
    }
}
