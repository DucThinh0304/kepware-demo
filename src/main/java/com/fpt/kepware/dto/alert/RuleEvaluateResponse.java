package com.fpt.kepware.dto.alert;

import java.util.Map;

public record RuleEvaluateResponse(
        Long ruleId,
        String ruleName,
        String mvelExpression,
        boolean matched,
        String renderedMessage,
        long evaluationTimeMicros,
        Map<String, Object> evaluatedSignals
) {
}
