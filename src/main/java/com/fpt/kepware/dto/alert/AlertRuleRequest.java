package com.fpt.kepware.dto.alert;

import java.time.Instant;

import jakarta.validation.Valid;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Size;

/**
 * Request payload for creating or updating an asset alert rule.
 * Supports either STRUCTURED (recursive multi-condition tree) or MVEL (direct business expression).
 */
public record AlertRuleRequest(
        @NotBlank(message = "name is required")
        @Size(max = 150, message = "name must be at most 150 characters")
        String name,

        @Size(max = 1000, message = "description must be at most 1000 characters")
        String description,

        @NotBlank(message = "channelName is required")
        @Size(max = 120, message = "channelName must be at most 120 characters")
        String channelName,

        @NotBlank(message = "assetName is required")
        @Size(max = 120, message = "assetName must be at most 120 characters")
        String assetName,

        RuleType ruleType,

        AlertSeverity severity,

        @Valid
        ConditionGroup conditionGroup,

        String mvelExpression,

        @Size(max = 1000, message = "messageTemplate must be at most 1000 characters")
        String messageTemplate,

        @Min(value = 0, message = "cooldownSeconds must be >= 0")
        Integer cooldownSeconds,

        Boolean autoResolve,

        Boolean enabled,

        // PUT only: the updatedAt the editor loaded; if the rule changed since, the save is refused (409)
        Instant expectedUpdatedAt
) {
    public RuleType resolvedRuleType() {
        if (ruleType != null) {
            return ruleType;
        }
        return conditionGroup != null ? RuleType.STRUCTURED : RuleType.MVEL;
    }

    public AlertSeverity resolvedSeverity() {
        return severity != null ? severity : AlertSeverity.WARNING;
    }

    public int resolvedCooldownSeconds() {
        return cooldownSeconds != null ? cooldownSeconds : 0;
    }

    public boolean resolvedAutoResolve() {
        return autoResolve == null || autoResolve;
    }

    public boolean resolvedEnabled() {
        return enabled == null || enabled;
    }
}
