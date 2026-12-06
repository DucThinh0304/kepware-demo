package com.fpt.kepware.service.alert;

import java.io.Serializable;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import com.fpt.kepware.exception.AlertRuleException;
import com.fpt.kepware.service.alert.SafeExpressionEngine.ExprNode;
import com.fpt.kepware.service.alert.SafeExpressionEngine.MissingValueException;
import com.fpt.kepware.service.alert.SafeExpressionEngine.ParsedExpression;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

/**
 * Sandboxed, allowlist-compiled expression engine shared by real-time alert rule evaluation
 * and dynamic per-file CSV signal filtering.
 *
 * <p>Expressions are parsed into a closed, reflection-free AST via {@link SafeExpressionEngine}
 * so arbitrary JVM method invocation, property traversal (e.g. {@code .class}), class loading,
 * loops, assignments, comments, and regex ReDoS cannot occur.
 */
@Component
public class MvelRuleEngine {

    private static final Logger log = LoggerFactory.getLogger(MvelRuleEngine.class);
    private static final int MAX_EXPRESSION_LENGTH = 4096;

    private static final Pattern TEMPLATE_PLACEHOLDER = Pattern.compile("\\$\\{([^}]+)}");

    private final Map<Long, CompiledRule> ruleCache = new ConcurrentHashMap<>();

    public record CompiledRule(String expression, Serializable compiledAst, Set<String> referencedSignals) {
    }

    /**
     * Validates security and syntax against the strict allowlist grammar, then compiles
     * the expression into a reusable, reflection-free AST.
     */
    public CompiledRule compile(String rawExpression) {
        if (rawExpression == null || rawExpression.isBlank()) {
            throw AlertRuleException.invalidExpression("MVEL expression must not be blank");
        }
        String expression = rawExpression.trim();
        if (expression.length() > MAX_EXPRESSION_LENGTH) {
            throw AlertRuleException.invalidExpression(
                    "MVEL expression exceeds maximum length of " + MAX_EXPRESSION_LENGTH + " characters");
        }

        ParsedExpression parsed = SafeExpressionEngine.parse(expression);
        return new CompiledRule(expression, parsed.root(), parsed.referencedSignals());
    }

    /**
     * Returns a cached compiled rule for the given rule ID, compiling it on first access or expression change.
     */
    public CompiledRule getOrCompile(Long ruleId, String expression) {
        CompiledRule existing = ruleCache.get(ruleId);
        if (existing != null && existing.expression().equals(expression)) {
            return existing;
        }
        CompiledRule compiled = compile(expression);
        ruleCache.put(ruleId, compiled);
        return compiled;
    }

    public void evictRule(Long ruleId) {
        if (ruleId != null) {
            ruleCache.remove(ruleId);
        }
    }

    public void evictAll() {
        ruleCache.clear();
    }

    /**
     * Evaluates a compiled boolean expression against the provided signal snapshot, optional previous snapshot,
     * and contextual metadata. Missing signals gracefully yield {@code false} instead of failing the pipeline.
     */
    public boolean evaluate(
            CompiledRule compiled,
            Map<String, Object> signals,
            Map<String, Object> prevSignals,
            Map<String, Object> metadata) {
        if (!(compiled.compiledAst() instanceof ExprNode root)) {
            throw AlertRuleException.invalidExpression("Unsupported compiled rule AST");
        }

        Map<String, Object> safeSignals = normalizeSignals(signals);
        Map<String, Object> safePrev = normalizeSignals(prevSignals);

        Map<String, Object> vars = new HashMap<>(safeSignals.size() + 8);
        if (metadata != null) {
            vars.putAll(metadata);
        }
        // Direct signal variables allow concise expressions like: Tag01_Temperature > 80 && Tag02_Pressure >= 50
        vars.putAll(safeSignals);
        // Canonical maps allow safe access for signal names with special chars or delta checks
        vars.put("signals", Collections.unmodifiableMap(safeSignals));
        vars.put("prev", Collections.unmodifiableMap(safePrev));

        try {
            Object result = root.eval(vars);
            if (result instanceof Boolean b) {
                return b;
            }
            if (result == null) {
                return false;
            }
            if (result instanceof Number n) {
                return n.doubleValue() != 0.0;
            }
            throw AlertRuleException.invalidExpression(
                    "MVEL expression must evaluate to a boolean, but returned: " + result.getClass().getSimpleName());
        } catch (MissingValueException e) {
            // Missing signal during cold start or sparse CSV row -> treat as non-matching
            log.debug("Expression evaluation skipped due to missing signal/null value in [{}]",
                    compiled.expression());
            return false;
        } catch (AlertRuleException e) {
            throw e;
        } catch (Exception e) {
            log.warn("Expression evaluation error for [{}]: {}", compiled.expression(), e.getMessage());
            return false;
        }
    }

    /**
     * Safe placeholder substitution for alert message templates (e.g., "High temp on ${asset}: ${Tag01_Temperature}").
     */
    public String renderMessage(
            String template,
            String ruleName,
            String channel,
            String asset,
            Map<String, Object> signals) {
        if (template == null || template.isBlank()) {
            return "Alert rule '" + ruleName + "' triggered on " + channel + "." + asset;
        }
        Matcher matcher = TEMPLATE_PLACEHOLDER.matcher(template);
        StringBuilder sb = new StringBuilder();
        while (matcher.find()) {
            String key = matcher.group(1).trim();
            Object value = switch (key) {
                case "rule", "ruleName" -> ruleName;
                case "channel", "channelName" -> channel;
                case "asset", "assetName", "device" -> asset;
                default -> signals != null ? signals.get(key) : null;
            };
            String replacement = value == null ? "null" : value.toString();
            matcher.appendReplacement(sb, Matcher.quoteReplacement(replacement));
        }
        matcher.appendTail(sb);
        return sb.toString();
    }

    private static Map<String, Object> normalizeSignals(Map<String, Object> raw) {
        if (raw == null || raw.isEmpty()) {
            return Map.of();
        }
        Map<String, Object> normalized = new HashMap<>(raw.size());
        for (Map.Entry<String, Object> entry : raw.entrySet()) {
            Object v = entry.getValue();
            if (v instanceof Number n && !(v instanceof Double)) {
                normalized.put(entry.getKey(), n.doubleValue());
            } else {
                normalized.put(entry.getKey(), v);
            }
        }
        return normalized;
    }
}
