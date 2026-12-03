package com.fpt.kepware.service.alert;

import java.io.Serializable;
import java.lang.reflect.Method;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import com.fpt.kepware.exception.AlertRuleException;

import org.mvel2.CompileException;
import org.mvel2.MVEL;
import org.mvel2.ParserContext;
import org.mvel2.PropertyAccessException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

/**
 * Sandboxed, pre-compiled MVEL expression engine shared by real-time alert rule evaluation
 * and dynamic per-file CSV signal filtering.
 */
@Component
public class MvelRuleEngine {

    private static final Logger log = LoggerFactory.getLogger(MvelRuleEngine.class);
    private static final int MAX_EXPRESSION_LENGTH = 4096;

    private static final Set<String> RESERVED_CONTEXT_KEYS = Set.of(
            "signals", "prev", "channel", "asset", "device", "publishMode", "timestamp",
            "true", "false", "null", "and", "or", "not", "empty", "nil",
            "abs", "min", "max", "round", "floor", "ceil", "sqrt", "pow", "avg", "coalesce",
            "contains", "toString", "length", "size", "isEmpty", "startsWith", "endsWith",
            "toLowerCase", "toUpperCase", "trim", "matches"
    );

    /**
     * Disallowed JVM classes, packages, reflection methods, and control-flow keywords
     * checked on the expression with string literals stripped.
     */
    private static final Pattern FORBIDDEN_IDENTIFIERS = Pattern.compile(
            "\\b("
                    + "Runtime|ProcessBuilder|System|Class|Thread|ThreadGroup|ClassLoader|SecurityManager"
                    + "|Unsafe|ScriptEngine|ScriptEngineManager|MVEL|Compiler|Method|Field|Constructor"
                    + "|File|Files|Paths|Path|URL|URI|Socket|ServerSocket|HttpClient"
                    + "|new|import|package|for|while|do|foreach|def|function|try|catch|finally|throw|synchronized|return"
                    + "|getClass|forName|getMethod|getDeclaredMethod|getField|getDeclaredField|newInstance|invoke"
                    + "|exec|exit|halt|loadLibrary|getenv|getProperty|setProperty|getRuntime|classLoader"
                    + ")\\b"
    );

    private static final Pattern FORBIDDEN_PACKAGES = Pattern.compile(
            "\\b(java|javax|jakarta|sun|jdk)\\s*\\.|\\b(com\\.sun|org\\.mvel|org\\.springframework)\\b"
    );

    /** Matches single '=' assignment (excluding ==, !=, >=, <=) and compound assignments (+=, -=, etc.). */
    private static final Pattern ASSIGNMENT_OPERATOR = Pattern.compile("(?<![=!<>+\\-*/%&|^])=(?!=)|[+\\-*/%&|^]=");
    private static final Pattern INVALID_OPERATOR_SEQUENCE = Pattern.compile(
            "(?:[<>]=?|[=!]=|&&|\\|\\|)\\s*(?:&&|\\|\\||[<>]=?|[=!]=)|(?:&&|\\|\\||[<>]=?|[=!]=)\\s*$");

    private static final Pattern SIGNALS_MAP_ACCESS = Pattern.compile("(?:signals|prev)\\s*\\[\\s*['\"]([^'\"]+)['\"]\\s*]");
    private static final Pattern IDENTIFIER_TOKEN = Pattern.compile("\\b([A-Za-z_][A-Za-z0-9_]*)\\b");
    private static final Pattern TEMPLATE_PLACEHOLDER = Pattern.compile("\\$\\{([^}]+)}");

    private final Map<Long, CompiledRule> ruleCache = new ConcurrentHashMap<>();

    public record CompiledRule(String expression, Serializable compiledAst, Set<String> referencedSignals) {
    }

    /**
     * Validates security and MVEL syntax, then compiles the expression into a reusable AST.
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

        validateSecurity(expression);
        validateBasicSyntax(expression);

        ParserContext context = createSafeParserContext();
        Serializable compiled;
        try {
            compiled = MVEL.compileExpression(expression, context);
        } catch (CompileException e) {
            throw AlertRuleException.invalidExpression("Invalid MVEL expression syntax: " + e.getMessage(), e);
        } catch (Exception e) {
            throw AlertRuleException.invalidExpression("Failed to compile MVEL expression: " + e.getMessage(), e);
        }

        Set<String> signals = extractReferencedSignals(expression);
        return new CompiledRule(expression, compiled, signals);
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
     * Evaluates a compiled boolean MVEL expression against the provided signal snapshot, optional previous snapshot,
     * and contextual metadata. Missing signals gracefully yield {@code false} instead of failing the pipeline.
     */
    public boolean evaluate(
            CompiledRule compiled,
            Map<String, Object> signals,
            Map<String, Object> prevSignals,
            Map<String, Object> metadata) {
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
            Object result = MVEL.executeExpression(compiled.compiledAst(), vars);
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
        } catch (PropertyAccessException | NullPointerException e) {
            // Missing signal during cold start or sparse CSV row -> treat as non-matching
            log.debug("MVEL evaluation skipped due to missing signal/null value in expression [{}]: {}",
                    compiled.expression(), e.getMessage());
            return false;
        } catch (AlertRuleException e) {
            throw e;
        } catch (Exception e) {
            log.warn("MVEL evaluation error for expression [{}]: {}", compiled.expression(), e.getMessage());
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

    void validateSecurity(String expression) {
        String stripped = stripQuotedLiterals(expression);

        if (stripped.contains(";")) {
            throw AlertRuleException.unsafeExpression(
                    "Semicolons and multi-statement expressions are not permitted in MVEL rules");
        }
        if (ASSIGNMENT_OPERATOR.matcher(stripped).find()) {
            throw AlertRuleException.unsafeExpression(
                    "Assignment operators are not permitted in MVEL rules (use == for equality)");
        }
        Matcher pkgMatcher = FORBIDDEN_PACKAGES.matcher(stripped);
        if (pkgMatcher.find()) {
            throw AlertRuleException.unsafeExpression(
                    "Forbidden Java package reference detected in MVEL expression: " + pkgMatcher.group());
        }
        Matcher idMatcher = FORBIDDEN_IDENTIFIERS.matcher(stripped);
        if (idMatcher.find()) {
            throw AlertRuleException.unsafeExpression(
                    "Forbidden identifier or construct detected in MVEL expression: " + idMatcher.group(1));
        }
    }

    private static void validateBasicSyntax(String expression) {
        String stripped = stripQuotedLiterals(expression);
        int parens = 0;
        int brackets = 0;
        for (int i = 0; i < stripped.length(); i++) {
            char c = stripped.charAt(i);
            if (c == '(') {
                parens++;
            } else if (c == ')') {
                parens--;
                if (parens < 0) {
                    throw AlertRuleException.invalidExpression("Unbalanced closing ')' in MVEL expression");
                }
            } else if (c == '[') {
                brackets++;
            } else if (c == ']') {
                brackets--;
                if (brackets < 0) {
                    throw AlertRuleException.invalidExpression("Unbalanced closing ']' in MVEL expression");
                }
            }
        }
        if (parens != 0 || brackets != 0) {
            throw AlertRuleException.invalidExpression("Unbalanced parentheses or brackets in MVEL expression");
        }
        if (INVALID_OPERATOR_SEQUENCE.matcher(stripped).find()) {
            throw AlertRuleException.invalidExpression("Malformed operator sequence in MVEL expression");
        }
    }

    static Set<String> extractReferencedSignals(String expression) {
        Set<String> found = new LinkedHashSet<>();

        Matcher mapMatcher = SIGNALS_MAP_ACCESS.matcher(expression);
        while (mapMatcher.find()) {
            found.add(mapMatcher.group(1));
        }

        String stripped = stripQuotedLiterals(expression);
        // Remove method calls like .contains( or .toString( before collecting bare variable identifiers
        String withoutMethods = stripped.replaceAll("\\.[A-Za-z_][A-Za-z0-9_]*\\s*\\(", "(");
        Matcher idMatcher = IDENTIFIER_TOKEN.matcher(withoutMethods);
        while (idMatcher.find()) {
            String token = idMatcher.group(1);
            if (!RESERVED_CONTEXT_KEYS.contains(token)) {
                found.add(token);
            }
        }
        return Collections.unmodifiableSet(found);
    }

    /**
     * Replaces single- and double-quoted string literals with empty quotes so security checks
     * do not produce false positives on harmless string constants (e.g. "SystemOK").
     */
    static String stripQuotedLiterals(String expression) {
        StringBuilder out = new StringBuilder(expression.length());
        char quote = 0;
        boolean escaped = false;
        for (int i = 0; i < expression.length(); i++) {
            char c = expression.charAt(i);
            if (quote != 0) {
                if (escaped) {
                    escaped = false;
                } else if (c == '\\') {
                    escaped = true;
                } else if (c == quote) {
                    out.append(quote);
                    quote = 0;
                }
            } else {
                if (c == '\'' || c == '"') {
                    quote = c;
                    out.append(c);
                } else {
                    out.append(c);
                }
            }
        }
        return out.toString();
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

    private static ParserContext createSafeParserContext() {
        ParserContext ctx = new ParserContext();
        try {
            registerHelper(ctx, "abs", MvelMathHelpers.class.getMethod("abs", Number.class));
            registerHelper(ctx, "min", MvelMathHelpers.class.getMethod("min", Number.class, Number.class));
            registerHelper(ctx, "max", MvelMathHelpers.class.getMethod("max", Number.class, Number.class));
            registerHelper(ctx, "round", MvelMathHelpers.class.getMethod("round", Number.class));
            registerHelper(ctx, "floor", MvelMathHelpers.class.getMethod("floor", Number.class));
            registerHelper(ctx, "ceil", MvelMathHelpers.class.getMethod("ceil", Number.class));
            registerHelper(ctx, "sqrt", MvelMathHelpers.class.getMethod("sqrt", Number.class));
            registerHelper(ctx, "pow", MvelMathHelpers.class.getMethod("pow", Number.class, Number.class));
            registerHelper(ctx, "avg", MvelMathHelpers.class.getMethod("avg", Number[].class));
            registerHelper(ctx, "coalesce", MvelMathHelpers.class.getMethod("coalesce", Object.class, Object.class));
        } catch (NoSuchMethodException e) {
            throw new IllegalStateException("Failed to register MVEL math helpers", e);
        }
        return ctx;
    }

    private static void registerHelper(ParserContext ctx, String name, Method method) {
        ctx.addImport(name, method);
    }
}
