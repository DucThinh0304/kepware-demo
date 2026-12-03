package com.fpt.kepware.service;

import java.io.IOException;
import java.io.StringWriter;
import java.io.Writer;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

import com.fpt.kepware.dto.PublishMode;

import org.springframework.stereotype.Service;

/**
 * Formats InfluxDB 3 wide-table telemetry rows into RFC 4180 UTF-8 CSV.
 */
@Service
public class CsvExportService {

    private static final List<String> FIXED_COLUMNS = List.of("time", "channel", "device", "publish_mode");
    private static final DateTimeFormatter FILE_TS = DateTimeFormatter.ofPattern("yyyyMMdd_HHmmss")
            .withZone(ZoneOffset.UTC);

    public void writeCsv(List<Map<String, Object>> rows, Writer writer) throws IOException {
        List<String> columns = resolveColumns(rows);
        writeRow(columns, writer);

        for (Map<String, Object> row : rows) {
            List<String> values = new ArrayList<>(columns.size());
            for (String col : columns) {
                Object val = row.get(col);
                values.add(val == null ? "" : val.toString());
            }
            writeRow(values, writer);
        }
        writer.flush();
    }

    public String toCsv(List<Map<String, Object>> rows) {
        StringWriter sw = new StringWriter();
        try {
            writeCsv(rows, sw);
        } catch (IOException e) {
            throw new IllegalStateException("Failed to render CSV", e);
        }
        return sw.toString();
    }

    public String buildFilename(String channel, String device, PublishMode mode, Instant generatedAt) {
        StringBuilder name = new StringBuilder("telemetry");
        if (channel != null && !channel.isBlank()) {
            name.append('_').append(sanitizeFilenamePart(channel));
        }
        if (device != null && !device.isBlank()) {
            name.append('_').append(sanitizeFilenamePart(device));
        }
        if (mode != null) {
            name.append('_').append(mode.name().toLowerCase());
        }
        name.append('_').append(FILE_TS.format(generatedAt)).append(".csv");
        return name.toString();
    }

    private static List<String> resolveColumns(List<Map<String, Object>> rows) {
        Set<String> dynamicColumns = new TreeSet<>();
        for (Map<String, Object> row : rows) {
            for (String key : row.keySet()) {
                if (!FIXED_COLUMNS.contains(key)) {
                    dynamicColumns.add(key);
                }
            }
        }
        List<String> columns = new ArrayList<>(FIXED_COLUMNS.size() + dynamicColumns.size());
        columns.addAll(FIXED_COLUMNS);
        columns.addAll(dynamicColumns);
        return columns;
    }

    private static void writeRow(List<String> cells, Writer writer) throws IOException {
        for (int i = 0; i < cells.size(); i++) {
            if (i > 0) {
                writer.write(',');
            }
            writer.write(escapeCell(cells.get(i)));
        }
        writer.write("\r\n");
    }

    static String escapeCell(String raw) {
        if (raw == null || raw.isEmpty()) {
            return "";
        }
        boolean needsQuotes = raw.indexOf(',') >= 0
                || raw.indexOf('"') >= 0
                || raw.indexOf('\n') >= 0
                || raw.indexOf('\r') >= 0;
        if (!needsQuotes) {
            return raw;
        }
        return "\"" + raw.replace("\"", "\"\"") + "\"";
    }

    private static String sanitizeFilenamePart(String part) {
        return part.trim().replaceAll("[^A-Za-z0-9_.-]", "_");
    }
}
