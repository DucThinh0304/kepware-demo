package com.fpt.kepware.service.alert;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.regex.Pattern;

import com.fpt.kepware.dto.alert.ConditionGroup;
import com.fpt.kepware.dto.alert.ConditionOperator;
import com.fpt.kepware.dto.alert.LogicalOperator;
import com.fpt.kepware.dto.alert.SignalCondition;
import com.fpt.kepware.exception.AlertRuleException;

import org.springframework.stereotype.Component;

/**
 * Validates recursive multi-condition rule trees and transpiles them into null-safe MVEL expressions.
 */
@Component
public class RuleExpressionBuilder {

    private static final int MAX_DEPTH = 10;
    private static final Pattern SAFE_SIGNAL_NAME = Pattern.compile("^[A-Za-z0-9_.:/\\- ]+$");

    public record TranspiledExpression(String mvelExpression, Set<String> referencedSignals) {
    }

    public TranspiledExpression build(ConditionGroup root) {
        if (root == null) {
            throw AlertRuleException.invalidCondition("conditionGroup is required for STRUCTURED rules");
        }
        Set<String> signals = new LinkedHashSet<>();
        String expr = buildGroup(root, 0, signals);
        return new TranspiledExpression(expr, Collections.unmodifiableSet(signals));
    }

    private String buildGroup(ConditionGroup group, int depth, Set<String> signals) {
        if (depth > MAX_DEPTH) {
            throw AlertRuleException.invalidCondition("Condition nesting exceeds maximum depth of " + MAX_DEPTH);
        }

        List<String> parts = new ArrayList<>();
        for (SignalCondition condition : group.conditions()) {
            parts.add(buildCondition(condition, signals));
        }
        for (ConditionGroup child : group.groups()) {
            parts.add(buildGroup(child, depth + 1, signals));
        }

        if (parts.isEmpty()) {
            throw AlertRuleException.invalidCondition("ConditionGroup must contain at least one condition or nested group");
        }

        if (parts.size() == 1) {
            return parts.getFirst();
        }

        String joiner = group.logic() == LogicalOperator.OR ? " || " : " && ";
        return "(" + String.join(joiner, parts) + ")";
    }

    private String buildCondition(SignalCondition condition, Set<String> signals) {
        if (condition == null) {
            throw AlertRuleException.invalidCondition("Condition entry must not be null");
        }
        String signalName = validateSignalName(condition.signalName(), "signalName");
        ConditionOperator op = condition.operator();
        if (op == null) {
            throw AlertRuleException.invalidCondition("operator is required for signal '" + signalName + "'");
        }
        signals.add(signalName);

        String leftRef = signalRef(signalName);

        if (condition.compareSignalName() != null && !condition.compareSignalName().isBlank()) {
            String rightSignal = validateSignalName(condition.compareSignalName(), "compareSignalName");
            signals.add(rightSignal);
            String rightRef = signalRef(rightSignal);
            String symbol = comparisonSymbol(op, signalName);
            return "(" + leftRef + " != null && " + rightRef + " != null && " + leftRef + " " + symbol + " " + rightRef + ")";
        }

        return switch (op) {
            case GT, GTE, LT, LTE -> {
                double threshold = requireNumber(condition.value(), "value", signalName, op);
                String symbol = comparisonSymbol(op, signalName);
                yield "(" + leftRef + " != null && " + leftRef + " " + symbol + " " + formatDouble(threshold) + ")";
            }
            case EQ, NEQ -> {
                if (condition.value() == null) {
                    throw AlertRuleException.invalidCondition(
                            "value is required for operator " + op + " on signal '" + signalName + "'");
                }
                String literal = formatLiteral(condition.value());
                String symbol = op == ConditionOperator.EQ ? "==" : "!=";
                yield "(" + leftRef + " != null && " + leftRef + " " + symbol + " " + literal + ")";
            }
            case BETWEEN -> {
                double min = requireNumber(condition.value(), "value (min)", signalName, op);
                double max = requireNumber(condition.maxValue(), "maxValue", signalName, op);
                if (min > max) {
                    throw AlertRuleException.invalidCondition(
                            "BETWEEN min (" + min + ") must be <= maxValue (" + max + ") for signal '" + signalName + "'");
                }
                yield "(" + leftRef + " != null && " + leftRef + " >= " + formatDouble(min)
                        + " && " + leftRef + " <= " + formatDouble(max) + ")";
            }
            case OUT_OF_RANGE -> {
                double min = requireNumber(condition.value(), "value (min)", signalName, op);
                double max = requireNumber(condition.maxValue(), "maxValue", signalName, op);
                if (min > max) {
                    throw AlertRuleException.invalidCondition(
                            "OUT_OF_RANGE min (" + min + ") must be <= maxValue (" + max + ") for signal '" + signalName + "'");
                }
                yield "(" + leftRef + " != null && (" + leftRef + " < " + formatDouble(min)
                        + " || " + leftRef + " > " + formatDouble(max) + "))";
            }
            case IN -> {
                List<Object> values = condition.values();
                if (values == null || values.isEmpty()) {
                    throw AlertRuleException.invalidCondition(
                            "values list must not be empty for operator IN on signal '" + signalName + "'");
                }
                List<String> comparisons = new ArrayList<>(values.size());
                for (Object item : values) {
                    if (item == null) {
                        throw AlertRuleException.invalidCondition(
                                "IN values list must not contain null for signal '" + signalName + "'");
                    }
                    comparisons.add(leftRef + " == " + formatLiteral(item));
                }
                yield "(" + leftRef + " != null && (" + String.join(" || ", comparisons) + "))";
            }
            case CONTAINS -> {
                if (condition.value() == null || condition.value().toString().isEmpty()) {
                    throw AlertRuleException.invalidCondition(
                            "Non-empty string value is required for operator CONTAINS on signal '" + signalName + "'");
                }
                String needle = escapeMvelString(condition.value().toString());
                yield "(" + leftRef + " != null && " + leftRef + ".toString().contains('" + needle + "'))";
            }
        };
    }

    private static String comparisonSymbol(ConditionOperator op, String signalName) {
        return switch (op) {
            case GT -> ">";
            case GTE -> ">=";
            case LT -> "<";
            case LTE -> "<=";
            case EQ -> "==";
            case NEQ -> "!=";
            default -> throw AlertRuleException.invalidCondition(
                    "Operator " + op + " is not supported for signal-to-signal comparison on '" + signalName + "'");
        };
    }

    private static String validateSignalName(String raw, String field) {
        if (raw == null || raw.isBlank()) {
            throw AlertRuleException.invalidCondition(field + " must not be blank");
        }
        String trimmed = raw.trim();
        if (!SAFE_SIGNAL_NAME.matcher(trimmed).matches()) {
            throw AlertRuleException.invalidCondition(
                    field + " contains unsupported characters: '" + trimmed + "'");
        }
        return trimmed;
    }

    private static double requireNumber(Object raw, String field, String signalName, ConditionOperator op) {
        if (raw instanceof Number n) {
            double d = n.doubleValue();
            if (Double.isNaN(d) || Double.isInfinite(d)) {
                throw AlertRuleException.invalidCondition(
                        field + " must be a finite number for operator " + op + " on signal '" + signalName + "'");
            }
            return d;
        }
        if (raw instanceof String s && !s.isBlank()) {
            try {
                double d = Double.parseDouble(s.trim());
                if (!Double.isNaN(d) && !Double.isInfinite(d)) {
                    return d;
                }
            } catch (NumberFormatException ignored) {
                // fall through
            }
        }
        throw AlertRuleException.invalidCondition(
                field + " must be numeric for operator " + op + " on signal '" + signalName + "'");
    }

    private static String signalRef(String signalName) {
        return "signals['" + escapeMvelString(signalName) + "']";
    }

    private static String formatLiteral(Object value) {
        if (value instanceof Number n) {
            return formatDouble(n.doubleValue());
        }
        if (value instanceof Boolean b) {
            return b.toString();
        }
        return "'" + escapeMvelString(value.toString()) + "'";
    }

    private static String formatDouble(double value) {
        return Double.toString(value);
    }

    private static String escapeMvelString(String value) {
        return value.replace("\\", "\\\\").replace("'", "\\'");
    }
}
