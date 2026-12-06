package com.fpt.kepware.service.onboarding;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.StringReader;

import com.fpt.kepware.dto.PublishMode;
import com.fpt.kepware.service.onboarding.OnboardingCsvParser.ParseOutcome;
import com.fpt.kepware.service.onboarding.OnboardingCsvParser.ParsedDeviceRow;

import org.junit.jupiter.api.Test;

class OnboardingCsvParserTest {

    private final OnboardingCsvParser parser = new OnboardingCsvParser();

    @Test
    void parsesSingleRowDelimitedMonitorsAllKeywordAndMergesRepeatedSerialRows() throws Exception {
        String csv = "\uFEFF" + """
                device_type,serial_number,device_name,monitors,device_address,publish_mode
                Pump,SN-PUMP-001,Cooling Pump A,"temperature;pressure|flow_rate",,CYCLE
                CNC_Machine,SN-CNC-001,CNC Mill 1,temperature,,ON_CHANGE
                CNC_Machine,SN-CNC-001,CNC Mill 1,vibration,,ON_CHANGE
                Motor,SN-MTR-001,Conveyor Motor 1,ALL,,
                Modbus_Pump,SN-MOD-001,Boiler Pump,"temperature,pressure",192.168.10.25.1,cycle
                """;

        ParseOutcome outcome = parser.parse(new StringReader(csv));

        assertThat(outcome.totalCsvRows()).isEqualTo(5);
        assertThat(outcome.errors()).isEmpty();
        assertThat(outcome.devices()).hasSize(4);

        ParsedDeviceRow pump = outcome.devices().get(0);
        assertThat(pump.serialNumber()).isEqualTo("SN-PUMP-001");
        assertThat(pump.deviceType()).isEqualTo("Pump");
        assertThat(pump.deviceName()).isEqualTo("Cooling Pump A");
        assertThat(pump.selectAllMonitors()).isFalse();
        assertThat(pump.monitors()).containsExactly("temperature", "pressure", "flow_rate");
        assertThat(pump.publishMode()).isEqualTo(PublishMode.CYCLE);

        // Merged repeated rows for SN-CNC-001
        ParsedDeviceRow cnc = outcome.devices().get(1);
        assertThat(cnc.serialNumber()).isEqualTo("SN-CNC-001");
        assertThat(cnc.monitors()).containsExactly("temperature", "vibration");
        assertThat(cnc.publishMode()).isEqualTo(PublishMode.ON_CHANGE);

        ParsedDeviceRow motor = outcome.devices().get(2);
        assertThat(motor.serialNumber()).isEqualTo("SN-MTR-001");
        assertThat(motor.selectAllMonitors()).isTrue();
        assertThat(motor.publishMode()).isNull();

        ParsedDeviceRow modbus = outcome.devices().get(3);
        assertThat(modbus.deviceAddress()).isEqualTo("192.168.10.25.1");
        assertThat(modbus.monitors()).containsExactly("temperature", "pressure");
        assertThat(modbus.publishMode()).isEqualTo(PublishMode.CYCLE);
    }

    @Test
    void isolatesMissingRequiredFieldsAndConflictingRepeatedSerialRows() throws Exception {
        String csv = """
                type,sn,name,metrics,mode
                Pump,,Missing Serial,temperature,CYCLE
                Pump,SN-CONFLICT-1,Unit A,temperature,CYCLE
                Motor,SN-CONFLICT-1,Unit A,rpm,CYCLE
                Pump,SN-BAD-MODE,Unit B,temperature,INVALID_MODE
                Pump,SN-GOOD-1,Unit Good,temperature,ON_CHANGE
                """;

        ParseOutcome outcome = parser.parse(new StringReader(csv));

        assertThat(outcome.totalCsvRows()).isEqualTo(5);
        assertThat(outcome.devices()).extracting(ParsedDeviceRow::serialNumber)
                .containsExactly("SN-GOOD-1");
        assertThat(outcome.errors()).hasSize(3);
        assertThat(outcome.errors().get(0).message()).contains("serial_number");
        assertThat(outcome.errors().get(1).message()).contains("invalid publish_mode");
        assertThat(outcome.errors().get(2).message()).contains("conflicting device_type");
    }

    @Test
    void rejectsCsvMissingRequiredHeaders() {
        String badCsv = "serial_number,device_name\nSN-1,Dev1\n";
        assertThatThrownBy(() -> parser.parse(new StringReader(badCsv)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("device_type");
    }
}
