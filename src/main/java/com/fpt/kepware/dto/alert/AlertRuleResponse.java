package com.fpt.kepware.dto.alert;

import java.time.Instant;
import java.util.Set;

public record AlertRuleResponse(
        Long id,
        String name,
        String description,
        String channelName,
        String assetName,
        RuleType ruleType,
        AlertSeverity severity,
        ConditionGroup conditionGroup,
        String mvelExpression,
        Set<String> referencedSignals,
        String messageTemplate,
        int cooldownSeconds,
        boolean autoResolve,
        boolean enabled,
        Instant createdAt,
        Instant updatedAt,
        String sourceFile
) {
    public static AlertRuleResponse from(AlertRule rule) {
        return new AlertRuleResponse(
                rule.id(),
                rule.name(),
                rule.description(),
                rule.channelName(),
                rule.assetName(),
                rule.ruleType(),
                rule.severity(),
                rule.conditionGroup(),
                rule.mvelExpression(),
                rule.referencedSignals(),
                rule.messageTemplate(),
                rule.cooldownSeconds(),
                rule.autoResolve(),
                rule.enabled(),
                rule.createdAt(),
                rule.updatedAt(),
                rule.sourceFile());
    }
}
