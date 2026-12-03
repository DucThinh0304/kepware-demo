package com.fpt.kepware.dto.alert;

import java.util.List;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;

/**
 * A single condition targeting an asset signal.
 * Supports comparing a signal against a constant threshold, a range (BETWEEN / OUT_OF_RANGE),
 * a list of allowed values (IN), a substring (CONTAINS), or another signal (compareSignalName).
 */
public record SignalCondition(
        @NotBlank(message = "signalName is required")
        String signalName,
        @NotNull(message = "operator is required")
        ConditionOperator operator,
        Object value,
        Object maxValue,
        List<Object> values,
        String compareSignalName
) {
    public static SignalCondition of(String signalName, ConditionOperator operator, Object value) {
        return new SignalCondition(signalName, operator, value, null, null, null);
    }

    public static SignalCondition between(String signalName, Object minValue, Object maxValue) {
        return new SignalCondition(signalName, ConditionOperator.BETWEEN, minValue, maxValue, null, null);
    }

    public static SignalCondition compareSignal(String signalName, ConditionOperator operator, String compareSignalName) {
        return new SignalCondition(signalName, operator, null, null, null, compareSignalName);
    }
}
