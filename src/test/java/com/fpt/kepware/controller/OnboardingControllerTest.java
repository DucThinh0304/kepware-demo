package com.fpt.kepware.controller;

import static org.hamcrest.Matchers.hasSize;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.delete;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.multipart;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.put;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fpt.kepware.config.OnboardingProperties;
import com.fpt.kepware.dto.PublishMode;
import com.fpt.kepware.dto.onboarding.DeviceDeletionResult;
import com.fpt.kepware.dto.onboarding.DeviceProvisioningResult;
import com.fpt.kepware.dto.onboarding.DeviceProvisioningResult.Action;
import com.fpt.kepware.dto.onboarding.OnboardedDeviceResponse;
import com.fpt.kepware.dto.onboarding.OnboardedDeviceStatus;
import com.fpt.kepware.dto.onboarding.OnboardingImportResponse;
import com.fpt.kepware.exception.GlobalExceptionHandler;
import com.fpt.kepware.service.CsvExportService;
import com.fpt.kepware.service.onboarding.DeviceOnboardingService;
import com.fpt.kepware.service.onboarding.DeviceTemplateCatalog;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.http.MediaType;
import org.springframework.mock.web.MockMultipartFile;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

class OnboardingControllerTest {

    @TempDir
    Path tempDir;

    private DeviceOnboardingService onboardingService;
    private DeviceTemplateCatalog templateCatalog;
    private MockMvc mockMvc;

    @BeforeEach
    void setUp() {
        onboardingService = mock(DeviceOnboardingService.class);
        OnboardingProperties props = new OnboardingProperties(
                tempDir.toString(), true, "Monitored", PublishMode.CYCLE, 1000, 1000,
                "tcp://127.0.0.1:1883", "AutoMqttCycle", "kepware/cycle", "AutoMqttOnChange", "kepware/onchange");
        templateCatalog = new DeviceTemplateCatalog(props, new ObjectMapper());
        templateCatalog.loadTemplates();

        OnboardingController controller = new OnboardingController(
                onboardingService, templateCatalog, new CsvExportService());
        mockMvc = MockMvcBuilders.standaloneSetup(controller)
                .setControllerAdvice(new GlobalExceptionHandler())
                .build();
    }

    @Test
    void handlesCsvImportDeviceListingTelemetryQueryAndTemplateUpsert() throws Exception {
        OnboardingImportResponse fakeResponse = new OnboardingImportResponse(
                true,
                Instant.parse("2026-12-06T10:00:00Z"),
                1,
                1,
                1,
                0,
                0,
                0,
                List.of(new DeviceProvisioningResult(
                        "SN-PUMP-001", "Pump", "Cooling Pump", Action.PLANNED_CREATE, PublishMode.CYCLE,
                        "SN-PUMP-001", "Cooling_Pump", "Monitored", "Simulator", "AutoMqttCycle",
                        List.of("temperature", "pressure"), List.of(), List.of(), null)));

        when(onboardingService.importCsv(any(), eq(true))).thenReturn(fakeResponse);

        MockMultipartFile file = new MockMultipartFile(
                "file", "devices.csv", "text/csv",
                "device_type,serial_number,device_name,monitors\nPump,SN-PUMP-001,Cooling Pump,temperature;pressure\n"
                        .getBytes(StandardCharsets.UTF_8));

        mockMvc.perform(multipart("/api/onboarding/import").file(file).param("dryRun", "true"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.dryRun").value(true))
                .andExpect(jsonPath("$.created").value(1))
                .andExpect(jsonPath("$.results[0].kepwareChannel").value("SN-PUMP-001"));

        OnboardedDeviceResponse device = new OnboardedDeviceResponse(
                1L, "SN-PUMP-001", "Pump", "Cooling Pump", "1", PublishMode.CYCLE,
                OnboardedDeviceStatus.PROVISIONED, null, "SN-PUMP-001", "Cooling_Pump",
                "Monitored", "Simulator", "AutoMqttCycle", List.of(),
                Instant.now(), Instant.now());
        when(onboardingService.listDevices(null, null)).thenReturn(List.of(device));
        when(onboardingService.queryTelemetryBySerial(eq("SN-PUMP-001"), any(), any(), any(), any(), anyInt()))
                .thenReturn(List.of(Map.of("time", "2026-12-06T10:00:00Z", "serial_number", "SN-PUMP-001", "temperature", 62.5)));

        mockMvc.perform(get("/api/onboarding/devices"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$", hasSize(1)))
                .andExpect(jsonPath("$[0].serialNumber").value("SN-PUMP-001"));

        mockMvc.perform(get("/api/onboarding/devices/SN-PUMP-001/telemetry"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$[0].temperature").value(62.5));

        mockMvc.perform(get("/api/onboarding/templates"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$[0].deviceType").isNotEmpty());

        mockMvc.perform(put("/api/onboarding/templates/Boiler")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {
                                  "deviceType": "Boiler",
                                  "driver": "Simulator",
                                  "metrics": {
                                    "steam_pressure": { "address": "R20", "dataType": 8 }
                                  }
                                }
                                """))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.deviceType").value("Boiler"));
    }

    @Test
    void rejectsEmptyCsvUpload() throws Exception {
        MockMultipartFile empty = new MockMultipartFile("file", "empty.csv", "text/csv", new byte[0]);
        when(onboardingService.importCsv(any(), anyBoolean())).thenThrow(new AssertionError("Should not invoke"));

        mockMvc.perform(multipart("/api/onboarding/import").file(empty))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.errorCode").value("INVALID_REQUEST"));
    }

    @Test
    void deletesOnboardedDeviceAndMapsNotFoundTo404() throws Exception {
        DeviceDeletionResult deleted = new DeviceDeletionResult(
                "SN-PUMP-001", "Pump", "Cooling Pump", "SN-PUMP-001", "Cooling_Pump",
                "AutoMqttCycle", true, true,
                List.of("SN-PUMP-001_Cooling_Pump_Monitored_temperature"), List.of());
        when(onboardingService.deleteDevice("SN-PUMP-001", true)).thenReturn(deleted);
        when(onboardingService.deleteDevice("SN-PUMP-001", false)).thenReturn(new DeviceDeletionResult(
                "SN-PUMP-001", "Pump", "Cooling Pump", "SN-PUMP-001", "Cooling_Pump",
                "AutoMqttCycle", false, false, List.of(), List.of()));
        when(onboardingService.deleteDevice("UNKNOWN", true))
                .thenThrow(new NoSuchElementException("Onboarded device not found for serialNumber='UNKNOWN'"));

        mockMvc.perform(delete("/api/onboarding/devices/SN-PUMP-001"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.serialNumber").value("SN-PUMP-001"))
                .andExpect(jsonPath("$.deleteFromKepware").value(true))
                .andExpect(jsonPath("$.kepwareChannelDeleted").value(true))
                .andExpect(jsonPath("$.deletedIotItems[0]").value("SN-PUMP-001_Cooling_Pump_Monitored_temperature"));

        mockMvc.perform(delete("/api/onboarding/devices/SN-PUMP-001").param("deleteFromKepware", "false"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.deleteFromKepware").value(false))
                .andExpect(jsonPath("$.kepwareChannelDeleted").value(false));

        verify(onboardingService).deleteDevice("SN-PUMP-001", true);
        verify(onboardingService).deleteDevice("SN-PUMP-001", false);

        mockMvc.perform(delete("/api/onboarding/devices/UNKNOWN"))
                .andExpect(status().isNotFound())
                .andExpect(jsonPath("$.errorCode").value("NOT_FOUND"));
    }
}
