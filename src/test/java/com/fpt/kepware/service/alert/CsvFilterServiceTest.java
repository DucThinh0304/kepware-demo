package com.fpt.kepware.service.alert;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.StringReader;
import java.io.StringWriter;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import com.fpt.kepware.service.alert.CsvFilterService.FilterResult;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class CsvFilterServiceTest {

    private CsvFilterService csvFilterService;

    @BeforeEach
    void setUp() {
        csvFilterService = new CsvFilterService(new MvelRuleEngine());
    }

    @Test
    void filtersDifferentCsvFilesWithDynamicSignalColumnsAndNumericCoercion(@TempDir Path tempDir) throws Exception {
        // File 1: Temperature & Pressure signals (includes value "9" vs "80" to prove numeric, not lexicographic compare)
        String csvFile1 = """
                time,channel,device,publish_mode,Tag01_Temperature,Tag02_Pressure,Note
                2026-12-01T10:00:00Z,DemoChannel,Device1,CYCLE,9,60,"Normal, startup"
                2026-12-01T10:00:02Z,DemoChannel,Device1,CYCLE,85.5,52.0,"Hot, high pressure"
                2026-12-01T10:00:04Z,DemoChannel,Device1,CYCLE,92.0,45.0,"Hot, low pressure"
                2026-12-01T10:00:06Z,DemoChannel,Device1,CYCLE,105.2,70.5,"Critical ""spike""\"
                """;

        Path input1 = tempDir.resolve("device1.csv");
        Path output1 = tempDir.resolve("out/device1_filtered.csv");
        Files.writeString(input1, csvFile1, StandardCharsets.UTF_8);

        FilterResult result1 = csvFilterService.filterFile(
                input1, output1, "Tag01_Temperature > 80 && Tag02_Pressure >= 50");

        assertThat(result1.totalRows()).isEqualTo(4);
        assertThat(result1.matchedRows()).isEqualTo(2);
        assertThat(Files.exists(output1)).isTrue();

        List<String> outLines1 = Files.readAllLines(output1, StandardCharsets.UTF_8);
        assertThat(outLines1).hasSize(3); // 1 header + 2 matched rows
        assertThat(outLines1.get(0)).isEqualTo("time,channel,device,publish_mode,Tag01_Temperature,Tag02_Pressure,Note");
        assertThat(outLines1.get(1)).contains("85.5,52.0,\"Hot, high pressure\"");
        assertThat(outLines1.get(2)).contains("105.2,70.5,\"Critical \"\"spike\"\"\"");

        // File 2: Completely different dynamic columns (Voltage, Current, Active) + formula expression
        String csvFile2 = """
                timestamp,Voltage,Current,Active
                1700000001000,220,10,true
                1700000002000,240,25,true
                1700000003000,240,30,false
                """;

        Path input2 = tempDir.resolve("electrical.csv");
        Path output2 = tempDir.resolve("out/electrical_filtered.csv");
        Files.writeString(input2, csvFile2, StandardCharsets.UTF_8);

        FilterResult result2 = csvFilterService.filterFile(
                input2, output2, "(Voltage * Current) >= 5000 && Active == true");

        assertThat(result2.totalRows()).isEqualTo(3);
        assertThat(result2.matchedRows()).isEqualTo(1);

        List<String> outLines2 = Files.readAllLines(output2, StandardCharsets.UTF_8);
        assertThat(outLines2).containsExactly(
                "timestamp,Voltage,Current,Active",
                "1700000002000,240,25,true"
        );
    }

    @Test
    void supportsPreviousRowDeltaFilteringAndPreservesHeaderWhenZeroRowsMatch() throws Exception {
        String csv = """
                time,Temp
                2026-12-01T10:00:00Z,20.0
                2026-12-01T10:00:02Z,22.0
                2026-12-01T10:00:04Z,38.0
                2026-12-01T10:00:06Z,39.0
                """;

        StringWriter outDelta = new StringWriter();
        FilterResult deltaResult = csvFilterService.filterCsv(
                new StringReader(csv), outDelta,
                "prev['Temp'] != null && abs(Temp - prev['Temp']) >= 10.0");

        assertThat(deltaResult.totalRows()).isEqualTo(4);
        assertThat(deltaResult.matchedRows()).isEqualTo(1);
        assertThat(outDelta.toString()).isEqualTo("time,Temp\r\n2026-12-01T10:00:04Z,38.0\r\n");

        // Zero matches still preserves valid CSV header
        StringWriter outEmpty = new StringWriter();
        FilterResult emptyResult = csvFilterService.filterCsv(
                new StringReader(csv), outEmpty, "Temp > 999");
        assertThat(emptyResult.totalRows()).isEqualTo(4);
        assertThat(emptyResult.matchedRows()).isEqualTo(0);
        assertThat(outEmpty.toString()).isEqualTo("time,Temp\r\n");
    }

    @Test
    void filtersInfluxRowMapsDynamically() {
        List<Map<String, Object>> rows = List.of(
                Map.of("time", "2026-12-01T10:00:00Z", "device", "Device1", "Tag01_Temperature", 40.0, "Tag04_MotorSpeed", 500.0),
                Map.of("time", "2026-12-01T10:00:02Z", "device", "Device1", "Tag01_Temperature", 85.0, "Tag04_MotorSpeed", 1200.0),
                Map.of("time", "2026-12-01T10:00:04Z", "device", "Device1", "Tag01_Temperature", 90.0, "Tag04_MotorSpeed", 800.0)
        );

        List<Map<String, Object>> matched = csvFilterService.filterRows(
                rows, "Tag01_Temperature > 80 && Tag04_MotorSpeed >= 1000");
        assertThat(matched).hasSize(1);
        assertThat(matched.getFirst().get("Tag01_Temperature")).isEqualTo(85.0);
    }
}
