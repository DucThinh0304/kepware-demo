package com.fpt.kepware.dto.alert;

import java.util.List;

import jakarta.validation.Valid;

/**
 * Recursive tree of signal conditions joined by AND or OR.
 * Supports arbitrary nesting such as (A AND B) OR (C AND D).
 */
public record ConditionGroup(
        LogicalOperator logic,
        @Valid
        List<SignalCondition> conditions,
        @Valid
        List<ConditionGroup> groups
) {
    public ConditionGroup {
        if (logic == null) {
            logic = LogicalOperator.AND;
        }
        conditions = conditions == null ? List.of() : List.copyOf(conditions);
        groups = groups == null ? List.of() : List.copyOf(groups);
    }

    public static ConditionGroup and(List<SignalCondition> conditions) {
        return new ConditionGroup(LogicalOperator.AND, conditions, List.of());
    }

    public static ConditionGroup or(List<SignalCondition> conditions) {
        return new ConditionGroup(LogicalOperator.OR, conditions, List.of());
    }
}
