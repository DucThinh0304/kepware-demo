package com.fpt.kepware.service.alert;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.Map;

import com.fpt.kepware.exception.AlertRuleException;
import com.fpt.kepware.service.alert.MvelRuleEngine.CompiledRule;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class MvelRuleEngineTest {

    private MvelRuleEngine engine;

    @BeforeEach
    void setUp() {
        engine = new MvelRuleEngine();
    }

    @Test
    void evaluatesCrossSignalArithmeticDeltaAndMathHelpers() {
        CompiledRule powerRule = engine.compile(
                "(Tag05_Voltage * Tag06_Current) > 5000 && Tag01_Temperature > 75.0");
        assertThat(powerRule.referencedSignals())
                .containsExactlyInAnyOrder("Tag05_Voltage", "Tag06_Current", "Tag01_Temperature");

        assertThat(engine.evaluate(powerRule, Map.of(
                "Tag05_Voltage", 230, "Tag06_Current", 25, "Tag01_Temperature", 80.5), Map.of(), Map.of())).isTrue();
        assertThat(engine.evaluate(powerRule, Map.of(
                "Tag05_Voltage", 230, "Tag06_Current", 10, "Tag01_Temperature", 80.5), Map.of(), Map.of())).isFalse();

        // Rate-of-change (delta) using prev map + abs() math helper
        CompiledRule deltaRule = engine.compile(
                "prev['Tag01_Temperature'] != null && abs(Tag01_Temperature - prev['Tag01_Temperature']) >= 10.0");
        assertThat(engine.evaluate(deltaRule,
                Map.of("Tag01_Temperature", 92.0),
                Map.of("Tag01_Temperature", 80.0),
                Map.of())).isTrue();
        assertThat(engine.evaluate(deltaRule,
                Map.of("Tag01_Temperature", 85.0),
                Map.of("Tag01_Temperature", 80.0),
                Map.of())).isFalse();
        // First tick (empty prev) returns false safely
        assertThat(engine.evaluate(deltaRule,
                Map.of("Tag01_Temperature", 92.0),
                Map.of(),
                Map.of())).isFalse();

        // avg() and max() helpers
        CompiledRule avgRule = engine.compile("avg(A, B, C) > 50 && max(A, B) >= 70");
        assertThat(engine.evaluate(avgRule, Map.of("A", 80, "B", 60, "C", 40), Map.of(), Map.of())).isTrue();
    }

    @Test
    void handlesMissingSignalsGracefullyWithoutThrowing() {
        CompiledRule compiled = engine.compile("Tag01_Temperature > 80 && Tag99_Missing > 10");
        assertThat(engine.evaluate(compiled, Map.of("Tag01_Temperature", 95.0), Map.of(), Map.of())).isFalse();
    }

    @Test
    void allowsHarmlessStringLiteralsContainingBlockedWords() {
        CompiledRule compiled = engine.compile("Status == 'SystemOK' && Category != 'ClassA'");
        assertThat(engine.evaluate(compiled, Map.of("Status", "SystemOK", "Category", "ClassB"), Map.of(), Map.of()))
                .isTrue();
    }

    @Test
    void sandboxRejectsUnsafeJavaExecutionReflectionLoopsAndAssignments() {
        String[] unsafeExpressions = {
                "Runtime.getRuntime().exec('calc')",
                "System.exit(0)",
                "java.lang.Runtime.getRuntime().exec('whoami')",
                "Class.forName('java.lang.Runtime')",
                "Tag01_Temperature.getClass().getName() == 'x'",
                "new java.io.File('/etc/passwd').exists()",
                "while (true) { 1 == 1 }",
                "for (int i = 0; i < 10; i++) { true }",
                "Tag01_Temperature = 100",
                "Tag01_Temperature > 10; Tag02_Pressure > 20",
                "\"\".class.getClassLoader().loadClass(\"java.lang.Runtime\")",
                "''.class.declaredMethods",
                "signals.class",
                "java/*bypass*/.lang.Runtime",
                "Tag01_Temperature > 10 // trailing comment",
                "Status.matches('(a+)+$')",
                "with (signals) { true }",
                "unknownFunc(1, 2)",
                "signals[Tag01_Temperature]",
                "Status.substring(0, 1)"
        };

        for (String expr : unsafeExpressions) {
            assertThatThrownBy(() -> engine.compile(expr))
                    .as("Expected unsafe MVEL rejection for: %s", expr)
                    .isInstanceOf(AlertRuleException.class)
                    .extracting(e -> ((AlertRuleException) e).getErrorCode())
                    .isEqualTo("UNSAFE_MVEL_EXPRESSION");
        }
    }

    @Test
    void supportsWhitelistedStringMethodsTernaryAndCoalesceSafely() {
        CompiledRule strRule = engine.compile(
                "Status.trim().toLowerCase().startsWith('fault') && Status.length() > 5");
        assertThat(engine.evaluate(strRule, Map.of("Status", "  FAULT_MOTOR  "), Map.of(), Map.of())).isTrue();
        assertThat(engine.evaluate(strRule, Map.of("Status", "OK"), Map.of(), Map.of())).isFalse();

        CompiledRule coalesceRule = engine.compile(
                "coalesce(MissingTag, -5) < 0 and (Temp > 50 ? true : false)");
        assertThat(engine.evaluate(coalesceRule, Map.of("Temp", 60.0), Map.of(), Map.of())).isTrue();
        assertThat(engine.evaluate(coalesceRule, Map.of("Temp", 20.0), Map.of(), Map.of())).isFalse();
    }

    @Test
    void rejectsInvalidMvelSyntaxAndRendersTemplatesSafely() {
        assertThatThrownBy(() -> engine.compile("Tag01_Temperature > && 80"))
                .isInstanceOf(AlertRuleException.class)
                .extracting(e -> ((AlertRuleException) e).getErrorCode())
                .isEqualTo("INVALID_MVEL_EXPRESSION");

        String msg = engine.renderMessage(
                "Overheat on ${channel}.${asset}: temp=${Tag01_Temperature}, missing=${Nope}",
                "HighTemp", "DemoChannel", "Device1", Map.of("Tag01_Temperature", 95.5));
        assertThat(msg).isEqualTo("Overheat on DemoChannel.Device1: temp=95.5, missing=null");
    }
}
