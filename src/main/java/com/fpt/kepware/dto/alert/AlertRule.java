package com.fpt.kepware.dto.alert;

import java.time.Instant;
import java.util.Set;

/**
 * Immutable domain representation of an alert rule loaded from a CSV rule file into the in-memory cache.
 */
public record AlertRule(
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
}
