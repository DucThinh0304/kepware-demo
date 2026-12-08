package com.fpt.kepware.service;

import java.io.IOException;
import java.io.StringWriter;
import java.io.Writer;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.LinkedHashMap;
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
    private static final Set<String> IDENTITY_COLUMNS = Set.of(
            "time", "channel", "device", "publish_mode", "serial_number", "device_type", "device_name",
            "bad_quality_tags");
    private static final DateTimeFormatter FILE_TS = DateTimeFormatter.ofPattern("yyyyMMdd_HHmmss")
            .withZone(ZoneOffset.UTC);

    public void writeCsv(List<Map<String, Object>> rows, Writer writer) throws IOException {
        writeCsv(resolveColumns(rows), rows, writer);
    }

    /** Writes the given columns in the given order (used for hand-written SQL results). */
    public void writeCsv(List<String> columns, List<Map<String, Object>> rows, Writer writer) throws IOException {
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

    /**
     * Export "by tag": keeps the identity columns plus the chosen tag columns, and drops rows where none
     * of the chosen tags has a value (e.g. ON_CHANGE rows for other tags). No tags = rows unchanged.
     */
    public static List<Map<String, Object>> selectTags(List<Map<String, Object>> rows, List<String> tags) {
        if (tags == null || tags.isEmpty()) {
            return rows;
        }
        List<Map<String, Object>> selected = new ArrayList<>();
        for (Map<String, Object> row : rows) {
            Map<String, Object> kept = new LinkedHashMap<>();
            boolean hasValue = false;
            for (Map.Entry<String, Object> entry : row.entrySet()) {
                if (IDENTITY_COLUMNS.contains(entry.getKey())) {
                    kept.put(entry.getKey(), entry.getValue());
                }
            }
            for (String tag : tags) {
                Object value = row.get(tag.trim());
                kept.put(tag.trim(), value);
                hasValue |= value != null;
            }
            if (hasValue) {
                selected.add(kept);
            }
        }
        return selected;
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
            for (Map.Entry<String, Object> entry : row.entrySet()) {
                String key = entry.getKey();
                if (!FIXED_COLUMNS.contains(key) && entry.getValue() != null) {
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
