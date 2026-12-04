package com.fpt.kepware.controller;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.asyncDispatch;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.delete;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.multipart;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.patch;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.put;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.request;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.stream.Stream;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fpt.kepware.dto.alert.AlertSeverity;
import com.fpt.kepware.dto.alert.AlertStatus;
import com.fpt.kepware.entity.AlertEventEntity;
import com.fpt.kepware.repository.AlertEventRepository;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.MediaType;
import org.springframework.mock.web.MockMultipartFile;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.MvcResult;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.web.context.WebApplicationContext;

@SpringBootTest(properties = {
        "mqtt.enabled=false",
        "influxdb.enabled=false",
        "opcua.enabled=false",
        "alerts.rules.auto-reload-enabled=false"
})
class AlertAndCsvFilterControllerTest {

    @TempDir
    static Path rulesTempDir;

    @DynamicPropertySource
    static void overrideRulesDir(DynamicPropertyRegistry registry) {
        registry.add("alerts.rules.directory", () -> rulesTempDir.toString());
    }

    @Autowired
    private WebApplicationContext webApplicationContext;

    @Autowired
    private AlertEventRepository alertEventRepository;

    @Autowired
    private ObjectMapper objectMapper;

    private MockMvc mockMvc;

    @BeforeEach
    void setUp() throws IOException {
        mockMvc = MockMvcBuilders.webAppContextSetup(webApplicationContext).build();
        alertEventRepository.deleteAll();
        try (Stream<Path> files = Files.list(rulesTempDir)) {
            for (Path file : files.toList()) {
                Files.deleteIfExists(file);
            }
        }
    }

    @Test
    void fullAlertRuleCrudCsvReloadValidateDryRunAndSecurityErrors() throws Exception {
        // Seed an always-on rule via CSV file and reload
        Files.writeString(rulesTempDir.resolve("always-on.csv"), """
                id,name,channel_name,asset_name,rule_type,severity,mvel_expression,enabled
                100,AlwaysOnRule,DemoChannel,Device1,MVEL,INFO,Tag03_Vibration > 8.5,true
                """, StandardCharsets.UTF_8);
        mockMvc.perform(post("/api/alert-rules/reload"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.totalRules").value(1));

        String createBody = """
                {
                  "name": "TempAndPressureRule",
                  "description": "High temp and pressure",
                  "channelName": "DemoChannel",
                  "assetName": "Device1",
                  "ruleType": "STRUCTURED",
                  "severity": "CRITICAL",
                  "conditionGroup": {
                    "logic": "AND",
                    "conditions": [
                      { "signalName": "Tag01_Temperature", "operator": "GT", "value": 80.0 },
                      { "signalName": "Tag02_Pressure", "operator": "GTE", "value": 50.0 }
                    ]
                  },
                  "messageTemplate": "Hot ${asset}: ${Tag01_Temperature}",
                  "cooldownSeconds": 30,
                  "autoResolve": true,
                  "enabled": true
                }
                """;

        // 1. CREATE -> 201 (written to alert-rules.csv + cached in memory)
        MvcResult createResult = mockMvc.perform(post("/api/alert-rules")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(createBody))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.name").value("TempAndPressureRule"))
                .andExpect(jsonPath("$.ruleType").value("STRUCTURED"))
                .andExpect(jsonPath("$.sourceFile").value("alert-rules.csv"))
                .andExpect(jsonPath("$.mvelExpression").isNotEmpty())
                .andReturn();

        JsonNode created = objectMapper.readTree(createResult.getResponse().getContentAsString());
        long ruleId = created.get("id").asLong();
        assertThat(Files.exists(rulesTempDir.resolve("alert-rules.csv"))).isTrue();

        // Duplicate name on same asset -> 409 CONFLICT
        mockMvc.perform(post("/api/alert-rules")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(createBody))
                .andExpect(status().isConflict())
                .andExpect(jsonPath("$.errorCode").value("ALERT_RULE_CONFLICT"));

        // 2. LIST, GET & CACHE STATUS
        mockMvc.perform(get("/api/alert-rules")
                        .param("channelName", "DemoChannel")
                        .param("assetName", "Device1"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.length()").value(2));

        mockMvc.perform(get("/api/alert-rules/cache/status"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.totalRules").value(2))
                .andExpect(jsonPath("$.filesScanned").value(2));

        // 3. DRY-RUN EVALUATE (matched = true)
        mockMvc.perform(post("/api/alert-rules/{id}/evaluate", ruleId)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"signals\":{\"Tag01_Temperature\":85.0,\"Tag02_Pressure\":55.0}}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.matched").value(true))
                .andExpect(jsonPath("$.renderedMessage").value("Hot Device1: 85.0"));

        // 4. UPDATE -> switch to custom MVEL expression and verify persistence across reload
        String updateBody = """
                {
                  "name": "TempAndPressureRule",
                  "channelName": "DemoChannel",
                  "assetName": "Device1",
                  "ruleType": "MVEL",
                  "severity": "WARNING",
                  "mvelExpression": "(Tag05_Voltage * Tag06_Current) > 5000",
                  "enabled": true
                }
                """;
        mockMvc.perform(put("/api/alert-rules/{id}", ruleId)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(updateBody))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.ruleType").value("MVEL"))
                .andExpect(jsonPath("$.severity").value("WARNING"));

        mockMvc.perform(post("/api/alert-rules/reload"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.totalRules").value(2));

        mockMvc.perform(get("/api/alert-rules/{id}", ruleId))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.mvelExpression").value("(Tag05_Voltage * Tag06_Current) > 5000"));

        // 5. DISABLE / ENABLE
        mockMvc.perform(patch("/api/alert-rules/{id}/disable", ruleId))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.enabled").value(false));
        mockMvc.perform(patch("/api/alert-rules/{id}/enable", ruleId))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.enabled").value(true));

        // 6. VALIDATE unsafe MVEL -> 400 UNSAFE_MVEL_EXPRESSION
        mockMvc.perform(post("/api/alert-rules/validate")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"ruleType\":\"MVEL\",\"mvelExpression\":\"Runtime.getRuntime().exec('ls')\"}"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.errorCode").value("UNSAFE_MVEL_EXPRESSION"));

        // 7. DELETE -> 204, subsequent GET -> 404 (and always-on rule remains untouched)
        mockMvc.perform(delete("/api/alert-rules/{id}", ruleId))
                .andExpect(status().isNoContent());
        mockMvc.perform(get("/api/alert-rules/{id}", ruleId))
                .andExpect(status().isNotFound())
                .andExpect(jsonPath("$.errorCode").value("ALERT_RULE_NOT_FOUND"));
        mockMvc.perform(get("/api/alert-rules/100"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.name").value("AlwaysOnRule"));
    }

    @Test
    void alertLifecycleAcknowledgeResolveAndCsvExport() throws Exception {
        mockMvc.perform(post("/api/alert-rules/reload")).andExpect(status().isOk());

        AlertEventEntity entity = new AlertEventEntity();
        entity.setRuleId(10L);
        entity.setRuleName("HighTemp");
        entity.setChannelName("DemoChannel");
        entity.setAssetName("Device1");
        entity.setPublishMode("ON_CHANGE");
        entity.setSeverity(AlertSeverity.CRITICAL);
        entity.setStatus(AlertStatus.OPEN);
        entity.setMessage("Temp > 80");
        entity.setMvelExpression("Tag01_Temperature > 80.0");
        entity.setSignalSnapshotJson("{\"Tag01_Temperature\":92.0}");
        entity.setTriggeredAt(Instant.parse("2026-12-01T10:00:00Z"));
        AlertEventEntity saved = alertEventRepository.save(entity);

        mockMvc.perform(get("/api/alerts").param("channelName", "DemoChannel"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.content.length()").value(1))
                .andExpect(jsonPath("$.content[0].status").value("OPEN"));

        mockMvc.perform(put("/api/alerts/{id}/acknowledge", saved.getId())
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"acknowledgedBy\":\"ops-1\",\"note\":\"Checking sensor\"}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("ACKNOWLEDGED"))
                .andExpect(jsonPath("$.acknowledgedBy").value("ops-1"));

        mockMvc.perform(put("/api/alerts/{id}/resolve", saved.getId()))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("RESOLVED"))
                .andExpect(jsonPath("$.resolvedAt").isNotEmpty());

        MvcResult asyncResult = mockMvc.perform(get("/api/alerts/export/csv")
                        .param("source", "postgres"))
                .andExpect(request().asyncStarted())
                .andReturn();

        MvcResult csvResult = mockMvc.perform(asyncDispatch(asyncResult))
                .andExpect(status().isOk())
                .andExpect(header().string("Content-Disposition", org.hamcrest.Matchers.containsString("alerts_postgres_")))
                .andReturn();

        assertThat(csvResult.getResponse().getContentAsString()).contains("HighTemp", "RESOLVED");

        mockMvc.perform(get("/api/alerts/status"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.alertsEnabled").value(true))
                .andExpect(jsonPath("$.postgresAlertsEnabled").value(true))
                .andExpect(jsonPath("$.cachedRulesCount").value(0));
    }

    @Test
    void uploadCsvWithDynamicMvelExpressionAndCachedRuleIdReturnsNewFilteredCsvFile() throws Exception {
        mockMvc.perform(post("/api/alert-rules/reload")).andExpect(status().isOk());

        String csvContent = """
                time,channel,device,publish_mode,Tag01_Temperature,Tag02_Pressure
                2026-12-01T10:00:00Z,DemoChannel,Device1,CYCLE,40.0,60.0
                2026-12-01T10:00:02Z,DemoChannel,Device1,CYCLE,85.0,55.0
                2026-12-01T10:00:04Z,DemoChannel,Device1,CYCLE,90.0,20.0
                2026-12-01T10:00:06Z,DemoChannel,Device1,CYCLE,95.5,75.0
                """;

        MockMultipartFile file = new MockMultipartFile(
                "file",
                "device1_raw.csv",
                "text/csv",
                csvContent.getBytes(StandardCharsets.UTF_8));

        // Dynamic expression #1
        MvcResult res1 = mockMvc.perform(multipart("/api/telemetry/filter/csv")
                        .file(file)
                        .param("expression", "Tag01_Temperature > 80.0 && Tag02_Pressure >= 50.0"))
                .andExpect(status().isOk())
                .andExpect(header().string("X-Total-Rows", "4"))
                .andExpect(header().string("X-Matched-Rows", "2"))
                .andExpect(header().string("Content-Disposition",
                        org.hamcrest.Matchers.containsString("device1_raw_filtered_")))
                .andReturn();

        assertThat(res1.getResponse().getContentAsString().lines().toList()).containsExactly(
                "time,channel,device,publish_mode,Tag01_Temperature,Tag02_Pressure",
                "2026-12-01T10:00:02Z,DemoChannel,Device1,CYCLE,85.0,55.0",
                "2026-12-01T10:00:06Z,DemoChannel,Device1,CYCLE,95.5,75.0"
        );

        // Dynamic filtering using a persisted CSV ruleId created via POST /api/alert-rules
        String ruleBody = """
                {
                  "name": "CsvFilterRule",
                  "channelName": "DemoChannel",
                  "assetName": "Device1",
                  "ruleType": "MVEL",
                  "severity": "WARNING",
                  "mvelExpression": "Tag01_Temperature > 90.0"
                }
                """;
        MvcResult createdRuleRes = mockMvc.perform(post("/api/alert-rules")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(ruleBody))
                .andExpect(status().isCreated())
                .andReturn();
        long savedRuleId = objectMapper.readTree(createdRuleRes.getResponse().getContentAsString()).get("id").asLong();

        MvcResult resByRule = mockMvc.perform(multipart("/api/telemetry/filter/csv")
                        .file(file)
                        .param("ruleId", String.valueOf(savedRuleId)))
                .andExpect(status().isOk())
                .andExpect(header().string("X-Total-Rows", "4"))
                .andExpect(header().string("X-Matched-Rows", "1"))
                .andReturn();
        assertThat(resByRule.getResponse().getContentAsString().lines().toList()).containsExactly(
                "time,channel,device,publish_mode,Tag01_Temperature,Tag02_Pressure",
                "2026-12-01T10:00:06Z,DemoChannel,Device1,CYCLE,95.5,75.0"
        );

        // Dynamic filtering using structured conditionGroupJson
        String conditionGroupJson = """
                {
                  "logic": "AND",
                  "conditions": [
                    { "signalName": "Tag01_Temperature", "operator": "LT", "value": 50.0 }
                  ]
                }
                """;
        MvcResult resByGroup = mockMvc.perform(multipart("/api/telemetry/filter/csv")
                        .file(file)
                        .param("conditionGroupJson", conditionGroupJson))
                .andExpect(status().isOk())
                .andExpect(header().string("X-Total-Rows", "4"))
                .andExpect(header().string("X-Matched-Rows", "1"))
                .andReturn();
        assertThat(resByGroup.getResponse().getContentAsString().lines().toList()).containsExactly(
                "time,channel,device,publish_mode,Tag01_Temperature,Tag02_Pressure",
                "2026-12-01T10:00:00Z,DemoChannel,Device1,CYCLE,40.0,60.0"
        );

        // Empty uploaded file -> 400 INVALID_REQUEST
        MockMultipartFile emptyFile = new MockMultipartFile("file", "empty.csv", "text/csv", new byte[0]);
        mockMvc.perform(multipart("/api/telemetry/filter/csv")
                        .file(emptyFile)
                        .param("expression", "Tag01_Temperature > 80.0"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.errorCode").value("INVALID_REQUEST"));
    }
}
