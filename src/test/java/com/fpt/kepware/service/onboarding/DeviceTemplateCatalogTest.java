package com.fpt.kepware.service.onboarding;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fpt.kepware.config.OnboardingProperties;
import com.fpt.kepware.dto.PublishMode;
import com.fpt.kepware.dto.onboarding.DeviceTemplate;
import com.fpt.kepware.dto.onboarding.MetricTemplate;
import com.fpt.kepware.service.onboarding.DeviceTemplateCatalog.ResolvedDeviceSpec;
import com.fpt.kepware.service.onboarding.OnboardingCsvParser.ParsedDeviceRow;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class DeviceTemplateCatalogTest {

    @TempDir
    Path tempDir;

    @Test
    void resolvesBuiltInTemplateWithOneToOneChannelNamedAfterSerialNumber() {
        DeviceTemplateCatalog catalog = createCatalog(true);
        catalog.loadTemplates();

        assertThat(catalog.listTemplates()).isNotEmpty();
        assertThat(catalog.findTemplate("pump")).isPresent();

        ParsedDeviceRow row = new ParsedDeviceRow(
                "SN-PUMP-042", "pump", "Cooling Pump A", null, null, false,
                List.of("temperature", "pressure"), 2);

        ResolvedDeviceSpec spec = catalog.resolve(row, null, null);
        assertThat(spec.kepwareChannel()).isEqualTo("SN-PUMP-042");
        assertThat(spec.kepwareDevice()).isEqualTo("Cooling_Pump_A");
        assertThat(spec.driver()).isEqualTo("Simulator");
        assertThat(spec.deviceId()).isEqualTo("1");
        assertThat(spec.kepwareTagGroup()).isEqualTo("Monitored");
        assertThat(spec.publishMode()).isEqualTo(PublishMode.CYCLE);
        assertThat(spec.metrics()).hasSize(2);
        assertThat(spec.metrics().get(0).metricName()).isEqualTo("temperature");
        assertThat(spec.metrics().get(0).fallbackUsed()).isFalse();
        assertThat(spec.warnings()).anyMatch(w -> w.contains("Sanitized device_name"));
    }

    @Test
    void fallsBackToSimulatorForUnknownDeviceTypeWhenAllowedAndRejectsWhenDisabled() {
        ParsedDeviceRow unknownRow = new ParsedDeviceRow(
                "SN.CUSTOM.01", "Custom_Robot", "Arm 1", null, PublishMode.ON_CHANGE, false,
                List.of("joint_angle", "torque"), 2);

        DeviceTemplateCatalog permissive = createCatalog(true);
        permissive.loadTemplates();
        ResolvedDeviceSpec spec = permissive.resolve(unknownRow, null, null);
        assertThat(spec.kepwareChannel()).isEqualTo("SN_CUSTOM_01");
        assertThat(spec.driver()).isEqualTo("Simulator");
        assertThat(spec.metrics()).extracting(DeviceTemplateCatalog.ResolvedMetric::kepwareAddress)
                .containsExactly("R0", "R1");
        assertThat(spec.warnings()).anyMatch(w -> w.contains("Simulator fallback"));

        DeviceTemplateCatalog strict = createCatalog(false);
        strict.loadTemplates();
        assertThatThrownBy(() -> strict.resolve(unknownRow, null, null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Unknown device_type");
    }

    @Test
    void requiresDeviceAddressForModbusTemplateAndSupportsSavingCustomTemplates() {
        DeviceTemplateCatalog catalog = createCatalog(true);
        catalog.loadTemplates();

        ParsedDeviceRow missingAddr = new ParsedDeviceRow(
                "SN-MOD-1", "Modbus_Pump", "Pump 1", null, null, false, List.of("temperature"), 2);
        assertThatThrownBy(() -> catalog.resolve(missingAddr, null, null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("device_address");

        DeviceTemplate custom = new DeviceTemplate(
                "Chiller",
                "Custom chiller template",
                "Simulator",
                0,
                false,
                "Sensors",
                PublishMode.ON_CHANGE,
                500,
                Map.of("inlet_temp", new MetricTemplate("inlet_temp", "R10", 8, 1, 500, 0.5, "C", "Inlet temp")));
        catalog.saveTemplate("Chiller", custom);

        // Reload into a fresh catalog pointing at the same tempDir -> verifies JSON persistence
        DeviceTemplateCatalog reloaded = createCatalog(true);
        reloaded.loadTemplates();
        assertThat(reloaded.findTemplate("chiller")).isPresent();
        assertThat(reloaded.findTemplate("chiller").orElseThrow().defaultTagGroup()).isEqualTo("Sensors");
    }

    private DeviceTemplateCatalog createCatalog(boolean allowFallback) {
        OnboardingProperties props = new OnboardingProperties(
                tempDir.toString(),
                allowFallback,
                "Monitored",
                PublishMode.CYCLE,
                1000,
                1000,
                "tcp://127.0.0.1:1883",
                "AutoMqttCycle",
                "kepware/cycle",
                "AutoMqttOnChange",
                "kepware/onchange");
        return new DeviceTemplateCatalog(props, new ObjectMapper());
    }
}
