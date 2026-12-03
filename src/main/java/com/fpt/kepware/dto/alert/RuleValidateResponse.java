package com.fpt.kepware.dto.alert;

import java.util.Set;

public record RuleValidateResponse(
        boolean valid,
        RuleType ruleType,
        String compiledMvelExpression,
        Set<String> referencedSignals
) {
}
