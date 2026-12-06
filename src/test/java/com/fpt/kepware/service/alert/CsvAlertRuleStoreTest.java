package com.fpt.kepware.service.alert;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fpt.kepware.config.AlertProperties;
import com.fpt.kepware.dto.alert.AlertRule;
import com.fpt.kepware.dto.alert.AlertRuleCacheStatusResponse;
import com.fpt.kepware.dto.alert.AlertSeverity;
import com.fpt.kepware.dto.alert.ConditionGroup;
import com.fpt.kepware.dto.alert.ConditionOperator;
import com.fpt.kepware.dto.alert.LogicalOperator;
import com.fpt.kepware.dto.alert.RuleType;
import com.fpt.kepware.dto.alert.SignalCondition;
import com.fpt.kepware.exception.AlertRuleException;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.context.ApplicationEventPublisher;

class CsvAlertRuleStoreTest {

    @TempDir
    Path tempDir;

    private MvelRuleEngine mvelRuleEngine;
    private List<AlertRuleChangedEvent> publishedEvents;
    private CsvAlertRuleStore store;

    @BeforeEach
    void setUp() {
        mvelRuleEngine = new MvelRuleEngine();
        publishedEvents = new ArrayList<>();
        ApplicationEventPublisher publisher = event -> {
            if (event instanceof AlertRuleChangedEvent changed) {
                publishedEvents.add(changed);
            }
        };
        AlertProperties props = new AlertProperties(
                true,
                false,
                new AlertProperties.Rules(tempDir.toString(), "alert-rules.csv", false, true, 5000L, true),
                new AlertProperties.Storage(true, false, "asset_alerts"));

        store = new CsvAlertRuleStore(
                props,
                new RuleExpressionBuilder(),
                mvelRuleEngine,
                new ObjectMapper(),
                publisher);
    }

    @Test
    void scansMultipleCsvFilesWithBomCamelCaseOptionalDefaultsAndQuotedJson() throws Exception {
        String structuredOnly = "\uFEFF" + """
                id,name,description,channel_name,asset_name,rule_type,severity,condition_group_json,mvel_expression,message_template,cooldown_seconds,auto_resolve,enabled
                1,HighTempAndPressure,"Structured rule, with comma",DemoChannel,Device1,STRUCTURED,CRITICAL,"{""logic"":""AND"",""conditions"":[{""signalName"":""Tag01_Temperature"",""operator"":""GT"",""value"":80.0},{""signalName"":""Tag02_Pressure"",""operator"":""GTE"",""value"":50.0}]}",,"Hot ${asset}: ${Tag01_Temperature}",30,true,true
                2,DisabledRule,"Disabled MVEL rule",DemoChannel,Device1,MVEL,INFO,,"Tag01_Temperature > 10",,0,false,false
                """;

        // Second file uses camelCase headers and omits optional columns (id, ruleType, severity, cooldown, autoResolve, enabled)
        String minimalMvelFile = """
                name,channelName,assetName,mvelExpression
                PowerSpike,DemoChannel,Device2,"(Tag05_Voltage * Tag06_Current) > 5000"
                """;

        Files.writeString(tempDir.resolve("01_structured.csv"), structuredOnly, StandardCharsets.UTF_8);
        Files.writeString(tempDir.resolve("02_minimal.csv"), minimalMvelFile, StandardCharsets.UTF_8);
        Files.writeString(tempDir.resolve("~temp_ignore.csv"), "name,channelName,assetName,mvelExpression\nBad,C,D,1==1\n", StandardCharsets.UTF_8);

        store.init();

        AlertRuleCacheStatusResponse status = store.getStatus();
        assertThat(status.filesScanned()).isEqualTo(2);
        assertThat(status.totalRules()).isEqualTo(3);
        assertThat(status.enabledRules()).isEqualTo(2);
        assertThat(status.errors()).isEmpty();
        assertThat(status.loadedFiles()).containsExactly("01_structured.csv", "02_minimal.csv");

        AlertRule structured = store.findById(1L).orElseThrow();
        assertThat(structured.ruleType()).isEqualTo(RuleType.STRUCTURED);
        assertThat(structured.severity()).isEqualTo(AlertSeverity.CRITICAL);
        assertThat(structured.referencedSignals()).containsExactly("Tag01_Temperature", "Tag02_Pressure");
        assertThat(structured.sourceFile()).isEqualTo("01_structured.csv");

        List<AlertRule> device1Enabled = store.findEnabledByAsset("DemoChannel", "Device1");
        assertThat(device1Enabled).extracting(AlertRule::id).containsExactly(1L);

        List<AlertRule> device2Enabled = store.findEnabledByAsset("DemoChannel", "Device2");
        assertThat(device2Enabled).hasSize(1);
        AlertRule powerSpike = device2Enabled.getFirst();
        assertThat(powerSpike.id()).isPositive();
        assertThat(powerSpike.ruleType()).isEqualTo(RuleType.MVEL);
        assertThat(powerSpike.severity()).isEqualTo(AlertSeverity.WARNING);
        assertThat(powerSpike.autoResolve()).isTrue();
        assertThat(powerSpike.enabled()).isTrue();
        assertThat(powerSpike.cooldownSeconds()).isZero();
    }

    @Test
    void isolatesInvalidUnsafeAndDuplicateRowsWithoutBlockingValidRules() throws Exception {
        String csv = """
                id,name,channel_name,asset_name,rule_type,mvel_expression
                10,ValidRule,DemoChannel,Device1,MVEL,Tag01_Temperature > 80
                11,UnsafeRule,DemoChannel,Device1,MVEL,Runtime.getRuntime().exec('ls')
                12,InvalidSyntax,DemoChannel,Device1,MVEL,Tag01_Temperature >
                10,DuplicateId,DemoChannel,Device2,MVEL,Tag01_Temperature > 50
                13,ValidRule,DemoChannel,Device1,MVEL,Tag01_Temperature > 90
                14,,DemoChannel,Device1,MVEL,Tag01_Temperature > 10
                """;
        Files.writeString(tempDir.resolve("mixed.csv"), csv, StandardCharsets.UTF_8);

        store.init();

        AlertRuleCacheStatusResponse status = store.getStatus();
        assertThat(status.totalRules()).isEqualTo(1);
        assertThat(status.errors()).hasSize(5);
        assertThat(store.findById(10L)).isPresent();
        assertThat(store.findById(10L).orElseThrow().name()).isEqualTo("ValidRule");
    }

    @Test
    void hotReloadsAddedModifiedAndDeletedFilesAndPublishesChangeEvents() throws Exception {
        Path ruleFile = tempDir.resolve("rules.csv");
        Files.writeString(ruleFile, """
                id,name,channel_name,asset_name,rule_type,mvel_expression,enabled
                100,TempAlert,DemoChannel,Device1,MVEL,Tag01_Temperature > 80,true
                """, StandardCharsets.UTF_8);

        store.init();
        assertThat(publishedEvents).isEmpty();
        assertThat(store.findEnabledByAsset("DemoChannel", "Device1")).hasSize(1);

        // Modify threshold and add a second file
        Thread.sleep(25);
        Files.writeString(ruleFile, """
                id,name,channel_name,asset_name,rule_type,mvel_expression,enabled
                100,TempAlert,DemoChannel,Device1,MVEL,Tag01_Temperature > 95,true
                """, StandardCharsets.UTF_8);
        Path extraFile = tempDir.resolve("extra.csv");
        Files.writeString(extraFile, """
                id,name,channel_name,asset_name,rule_type,mvel_expression,enabled
                101,PressAlert,DemoChannel,Device1,MVEL,Tag02_Pressure > 50,true
                """, StandardCharsets.UTF_8);

        store.pollForChanges();

        assertThat(store.findById(100L).orElseThrow().mvelExpression()).isEqualTo("Tag01_Temperature > 95");
        assertThat(store.findById(101L)).isPresent();
        assertThat(publishedEvents).containsExactlyInAnyOrder(
                new AlertRuleChangedEvent(100L, true),
                new AlertRuleChangedEvent(101L, false));

        publishedEvents.clear();
        Files.delete(extraFile);

        store.pollForChanges();

        assertThat(store.findById(101L)).isEmpty();
        assertThat(publishedEvents).containsExactly(new AlertRuleChangedEvent(101L, true));
    }

    @Test
    void crudWriteBackPersistsAcrossReloadAndIsolatesOwningCsvFiles() throws Exception {
        Files.writeString(tempDir.resolve("always-on.csv"), """
                id,name,channel_name,asset_name,rule_type,mvel_expression,enabled
                50,AlwaysOnVibration,DemoChannel,Device1,MVEL,Tag03_Vibration > 8.5,true
                """, StandardCharsets.UTF_8);

        store.init();
        assertThat(store.findById(50L)).isPresent();

        ConditionGroup group = new ConditionGroup(
                LogicalOperator.AND,
                List.of(SignalCondition.of("Tag01_Temperature", ConditionOperator.GT, 80.0)),
                List.of());
        RuleExpressionBuilder.TranspiledExpression transpiled = new RuleExpressionBuilder().build(group);

        AlertRule createdStructured = store.create(new AlertRule(
                null, "TempRule", "Desc, comma", "DemoChannel", "Device1",
                RuleType.STRUCTURED, AlertSeverity.CRITICAL, group,
                transpiled.mvelExpression(), transpiled.referencedSignals(),
                "Hot ${asset}", 30, true, true, null, null, null));
        AlertRule createdMvel = store.create(new AlertRule(
                null, "PowerRule", null, "DemoChannel", "Device1",
                RuleType.MVEL, AlertSeverity.WARNING, null,
                "(Tag05_Voltage * Tag06_Current) > 5000", Set.of("Tag05_Voltage", "Tag06_Current"),
                null, 0, true, true, null, null, null));

        assertThat(createdStructured.id()).isEqualTo(51L);
        assertThat(createdStructured.sourceFile()).isEqualTo("alert-rules.csv");
        assertThat(createdMvel.id()).isEqualTo(52L);
        assertThat(Files.exists(tempDir.resolve("alert-rules.csv"))).isTrue();

        // Duplicate name on same asset -> conflict
        assertThatThrownBy(() -> store.create(new AlertRule(
                null, "TempRule", null, "DemoChannel", "Device1",
                RuleType.MVEL, AlertSeverity.WARNING, null, "Tag01_Temperature > 90",
                Set.of("Tag01_Temperature"), null, 0, true, true, null, null, null)))
                .isInstanceOf(AlertRuleException.class)
                .extracting(e -> ((AlertRuleException) e).getErrorCode())
                .isEqualTo("ALERT_RULE_CONFLICT");

        // pollForChanges right after API write must NOT trigger redundant reloads
        publishedEvents.clear();
        store.pollForChanges();
        assertThat(publishedEvents).isEmpty();

        // Update always-on rule #50 in its owning file (always-on.csv) & disable #52 in alert-rules.csv
        store.update(50L, new AlertRule(
                50L, "AlwaysOnVibration", "Updated", "DemoChannel", "Device1",
                RuleType.MVEL, AlertSeverity.CRITICAL, null, "Tag03_Vibration > 10.0",
                Set.of("Tag03_Vibration"), null, 0, true, true, null, null, null));
        store.setEnabled(52L, false);
        store.delete(51L);

        // Full rescan from disk confirms all mutations persisted cleanly in each owning CSV file
        AlertRuleCacheStatusResponse reloaded = store.reload();
        assertThat(reloaded.errors()).isEmpty();
        assertThat(reloaded.totalRules()).isEqualTo(2);
        assertThat(store.findById(51L)).isEmpty();
        assertThat(store.findById(50L).orElseThrow().mvelExpression()).isEqualTo("Tag03_Vibration > 10.0");
        assertThat(store.findById(50L).orElseThrow().sourceFile()).isEqualTo("always-on.csv");
        assertThat(store.findById(52L).orElseThrow().enabled()).isFalse();
        assertThat(store.findById(52L).orElseThrow().sourceFile()).isEqualTo("alert-rules.csv");

        // Two editors loaded rule #50 at the same version (updatedAt survives the CSV round-trip)
        java.time.Instant loaded = store.findById(50L).orElseThrow().updatedAt();
        AlertRule edit = new AlertRule(
                50L, "AlwaysOnVibration", "First editor", "DemoChannel", "Device1",
                RuleType.MVEL, AlertSeverity.CRITICAL, null, "Tag03_Vibration > 11.0",
                Set.of("Tag03_Vibration"), null, 0, true, true, null, null, null);
        store.update(50L, edit, loaded);
        assertThatThrownBy(() -> store.update(50L, edit, loaded))
                .isInstanceOf(AlertRuleException.class)
                .extracting(e -> ((AlertRuleException) e).getErrorCode())
                .isEqualTo("ALERT_RULE_CONFLICT");
        assertThat(store.findById(50L).orElseThrow().description()).isEqualTo("First editor");
    }
}
