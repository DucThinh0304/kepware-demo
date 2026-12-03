package com.fpt.kepware.service.alert;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.List;
import java.util.Map;

import com.fpt.kepware.dto.alert.ConditionGroup;
import com.fpt.kepware.dto.alert.ConditionOperator;
import com.fpt.kepware.dto.alert.LogicalOperator;
import com.fpt.kepware.dto.alert.SignalCondition;
import com.fpt.kepware.exception.AlertRuleException;
import com.fpt.kepware.service.alert.RuleExpressionBuilder.TranspiledExpression;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class RuleExpressionBuilderTest {

    private RuleExpressionBuilder builder;
    private MvelRuleEngine engine;

    @BeforeEach
    void setUp() {
        builder = new RuleExpressionBuilder();
        engine = new MvelRuleEngine();
    }

    @Test
    void transpilesNestedAndOrConditionGroupsAndEvaluatesAccurately() {
        ConditionGroup root = new ConditionGroup(
                LogicalOperator.OR,
                List.of(SignalCondition.of("Tag03_Vibration", ConditionOperator.GT, 8.5)),
                List.of(new ConditionGroup(
                        LogicalOperator.AND,
                        List.of(
                                SignalCondition.of("Tag01_Temperature", ConditionOperator.GT, 80.0),
                                SignalCondition.of("Tag02_Pressure", ConditionOperator.GTE, 50.0)
                        ),
                        List.of()
                ))
        );

        TranspiledExpression transpiled = builder.build(root);
        assertThat(transpiled.referencedSignals())
                .containsExactly("Tag03_Vibration", "Tag01_Temperature", "Tag02_Pressure");

        MvelRuleEngine.CompiledRule compiled = engine.compile(transpiled.mvelExpression());

        // Matches nested AND branch
        assertThat(engine.evaluate(compiled, Map.of(
                "Tag01_Temperature", 85.0, "Tag02_Pressure", 50.0, "Tag03_Vibration", 2.0), Map.of(), Map.of()))
                .isTrue();

        // Matches top-level OR branch
        assertThat(engine.evaluate(compiled, Map.of(
                "Tag01_Temperature", 40.0, "Tag02_Pressure", 20.0, "Tag03_Vibration", 9.1), Map.of(), Map.of()))
                .isTrue();

        // Neither branch matches
        assertThat(engine.evaluate(compiled, Map.of(
                "Tag01_Temperature", 85.0, "Tag02_Pressure", 49.9, "Tag03_Vibration", 8.5), Map.of(), Map.of()))
                .isFalse();
    }

    @Test
    void supportsBetweenOutOfRangeInContainsAndSignalToSignalComparison() {
        ConditionGroup group = ConditionGroup.and(List.of(
                SignalCondition.between("Temp", 20, 100),
                new SignalCondition("Pressure", ConditionOperator.OUT_OF_RANGE, 10, 50, null, null),
                new SignalCondition("Mode", ConditionOperator.IN, null, null, List.of(1, 2, 3), null),
                SignalCondition.of("StatusText", ConditionOperator.CONTAINS, "FAULT"),
                SignalCondition.compareSignal("Temp", ConditionOperator.GT, "AmbientTemp")
        ));

        TranspiledExpression transpiled = builder.build(group);
        assertThat(transpiled.referencedSignals())
                .containsExactlyInAnyOrder("Temp", "Pressure", "Mode", "StatusText", "AmbientTemp");

        MvelRuleEngine.CompiledRule compiled = engine.compile(transpiled.mvelExpression());

        assertThat(engine.evaluate(compiled, Map.of(
                "Temp", 65.0,
                "Pressure", 55.0,
                "Mode", 2.0,
                "StatusText", "MOTOR_FAULT_01",
                "AmbientTemp", 30.0), Map.of(), Map.of())).isTrue();

        // Pressure inside [10, 50] fails OUT_OF_RANGE
        assertThat(engine.evaluate(compiled, Map.of(
                "Temp", 65.0,
                "Pressure", 30.0,
                "Mode", 2.0,
                "StatusText", "MOTOR_FAULT_01",
                "AmbientTemp", 30.0), Map.of(), Map.of())).isFalse();

        // Temp <= AmbientTemp fails signal-to-signal comparison
        assertThat(engine.evaluate(compiled, Map.of(
                "Temp", 25.0,
                "Pressure", 55.0,
                "Mode", 2.0,
                "StatusText", "MOTOR_FAULT_01",
                "AmbientTemp", 30.0), Map.of(), Map.of())).isFalse();
    }

    @Test
    void rejectsInvalidConditionsAndEmptyGroups() {
        assertThatThrownBy(() -> builder.build(new ConditionGroup(LogicalOperator.AND, List.of(), List.of())))
                .isInstanceOf(AlertRuleException.class)
                .hasMessageContaining("at least one condition");

        assertThatThrownBy(() -> builder.build(ConditionGroup.and(List.of(
                SignalCondition.between("Temp", 100, 20)))))
                .isInstanceOf(AlertRuleException.class)
                .hasMessageContaining("min");

        assertThatThrownBy(() -> builder.build(ConditionGroup.and(List.of(
                SignalCondition.of("Temp", ConditionOperator.GT, "not-a-number")))))
                .isInstanceOf(AlertRuleException.class)
                .hasMessageContaining("numeric");

        assertThatThrownBy(() -> builder.build(ConditionGroup.and(List.of(
                new SignalCondition("Mode", ConditionOperator.IN, null, null, List.of(), null)))))
                .isInstanceOf(AlertRuleException.class)
                .hasMessageContaining("values list");
    }
}
