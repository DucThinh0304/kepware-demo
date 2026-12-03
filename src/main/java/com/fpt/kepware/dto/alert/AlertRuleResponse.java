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
        Instant updatedAt
) {
}
