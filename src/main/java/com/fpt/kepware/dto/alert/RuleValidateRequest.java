package com.fpt.kepware.dto.alert;

import jakarta.validation.Valid;

public record RuleValidateRequest(
        RuleType ruleType,
        @Valid
        ConditionGroup conditionGroup,
        String mvelExpression
) {
    public RuleType resolvedRuleType() {
        if (ruleType != null) {
            return ruleType;
        }
        return conditionGroup != null ? RuleType.STRUCTURED : RuleType.MVEL;
    }
}
