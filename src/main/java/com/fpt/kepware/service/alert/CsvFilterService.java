package com.fpt.kepware.service.alert;

import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.IOException;
import java.io.Reader;
import java.io.Writer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import com.fpt.kepware.exception.AlertRuleException;

import org.springframework.stereotype.Service;

/**
 * Dynamically filters CSV signal files and InfluxDB query rows using compiled MVEL expressions,
 * producing a new CSV result file containing only rows that satisfy the configured expression.
 *
 * Column headers are bound dynamically per file (supporting arbitrary signal names),
 * with numeric/boolean type coercion for accurate MVEL evaluation while preserving exact
 * original cell formatting and column order in the output CSV.
 */
@Service
public class CsvFilterService {

    private static final DateTimeFormatter FILE_TS = DateTimeFormatter.ofPattern("yyyyMMdd_HHmmss")
            .withZone(ZoneOffset.UTC);

    private final MvelRuleEngine mvelRuleEngine;

    public CsvFilterService(MvelRuleEngine mvelRuleEngine) {
        this.mvelRuleEngine = mvelRuleEngine;
    }

    public record FilterResult(
            long totalRows,
            long matchedRows,
            String expression,
            List<String> columns
    ) {
    }

    /**
     * Filters an input CSV file on disk using a dynamic MVEL expression and writes the matching
     * rows to a new output CSV file (creating parent directories if needed).
     */
    public FilterResult filterFile(Path inputFile, Path outputFile, String mvelExpression) throws IOException {
        if (inputFile == null || !Files.isRegularFile(inputFile)) {
            throw new IllegalArgumentException("Input CSV file does not exist: " + inputFile);
        }
        if (outputFile == null) {
            throw new IllegalArgumentException("Output CSV file path must not be null");
        }
        Path parent = outputFile.toAbsolutePath().getParent();
        if (parent != null) {
            Files.createDirectories(parent);
        }
        try (BufferedReader reader = Files.newBufferedReader(inputFile, StandardCharsets.UTF_8);
             BufferedWriter writer = Files.newBufferedWriter(outputFile, StandardCharsets.UTF_8)) {
            return filterCsv(reader, writer, mvelExpression);
        }
    }

    /**
     * Parses RFC 4180 CSV from {@code input}, evaluates {@code mvelExpression} dynamically per row,
     * and writes the header + matched rows to {@code output}.
     */
    public FilterResult filterCsv(Reader input, Writer output, String mvelExpression) throws IOException {
        MvelRuleEngine.CompiledRule compiled = mvelRuleEngine.compile(mvelExpression);
        List<List<String>> allRecords = parseCsvRecords(input);
        if (allRecords.isEmpty()) {
            throw AlertRuleException.invalidCondition("CSV file is empty (missing header row)");
        }

        List<String> rawHeaders = allRecords.getFirst();
        List<String> headers = new ArrayList<>(rawHeaders.size());
        for (int i = 0; i < rawHeaders.size(); i++) {
            String h = rawHeaders.get(i);
            if (i == 0 && h.startsWith("\uFEFF")) {
                h = h.substring(1); // Strip UTF-8 BOM if present
            }
            headers.add(h.trim());
        }

        writeCsvRow(headers, output);

        long totalRows = 0;
        long matchedRows = 0;
        Map<String, Object> prevSignals = Map.of();

        for (int rowIdx = 1; rowIdx < allRecords.size(); rowIdx++) {
            List<String> cells = allRecords.get(rowIdx);
            if (isBlankRow(cells)) {
                continue;
            }
            totalRows++;

            Map<String, Object> currentSignals = new LinkedHashMap<>(headers.size());
            List<String> normalizedCells = new ArrayList<>(headers.size());
            for (int col = 0; col < headers.size(); col++) {
                String rawCell = col < cells.size() ? cells.get(col) : "";
                normalizedCells.add(rawCell);
                currentSignals.put(headers.get(col), coerceCellValue(rawCell));
            }

            Map<String, Object> metadata = buildRowMetadata(currentSignals, totalRows);
            boolean matched = mvelRuleEngine.evaluate(compiled, currentSignals, prevSignals, metadata);
            if (matched) {
                writeCsvRow(normalizedCells, output);
                matchedRows++;
            }
            prevSignals = currentSignals;
        }

        output.flush();
        return new FilterResult(totalRows, matchedRows, compiled.expression(), Collections.unmodifiableList(headers));
    }

    /**
     * Filters structured row maps (e.g., InfluxDB 3 SQL rows) using a dynamic MVEL expression.
     */
    public List<Map<String, Object>> filterRows(List<Map<String, Object>> rows, String mvelExpression) {
        MvelRuleEngine.CompiledRule compiled = mvelRuleEngine.compile(mvelExpression);
        if (rows == null || rows.isEmpty()) {
            return List.of();
        }

        List<Map<String, Object>> matched = new ArrayList<>();
        Map<String, Object> prevSignals = Map.of();
        long rowNum = 0;

        for (Map<String, Object> row : rows) {
            rowNum++;
            Map<String, Object> typedSignals = new LinkedHashMap<>(row.size());
            for (Map.Entry<String, Object> entry : row.entrySet()) {
                Object val = entry.getValue();
                if (val instanceof String s) {
                    typedSignals.put(entry.getKey(), coerceCellValue(s));
                } else {
                    typedSignals.put(entry.getKey(), val);
                }
            }

            Map<String, Object> metadata = buildRowMetadata(typedSignals, rowNum);
            if (mvelRuleEngine.evaluate(compiled, typedSignals, prevSignals, metadata)) {
                matched.add(row);
            }
            prevSignals = typedSignals;
        }
        return matched;
    }

    public String buildFilteredFilename(String originalFilename, Instant generatedAt) {
        String base = "filtered_signals";
        if (originalFilename != null && !originalFilename.isBlank()) {
            String nameOnly = originalFilename.replace('\\', '/');
            int slash = nameOnly.lastIndexOf('/');
            if (slash >= 0) {
                nameOnly = nameOnly.substring(slash + 1);
            }
            if (nameOnly.toLowerCase().endsWith(".csv")) {
                nameOnly = nameOnly.substring(0, nameOnly.length() - 4);
            }
            String sanitized = nameOnly.trim().replaceAll("[^A-Za-z0-9_.-]", "_");
            if (!sanitized.isBlank()) {
                base = sanitized;
            }
        }
        return base + "_filtered_" + FILE_TS.format(generatedAt) + ".csv";
    }

    private static Map<String, Object> buildRowMetadata(Map<String, Object> rowSignals, long rowIndex) {
        Map<String, Object> metadata = new LinkedHashMap<>();
        metadata.put("rowIndex", rowIndex);
        if (rowSignals.containsKey("channel")) {
            metadata.put("channel", rowSignals.get("channel"));
        }
        if (rowSignals.containsKey("device")) {
            metadata.put("asset", rowSignals.get("device"));
            metadata.put("device", rowSignals.get("device"));
        }
        if (rowSignals.containsKey("publish_mode")) {
            metadata.put("publishMode", rowSignals.get("publish_mode"));
        }
        if (rowSignals.containsKey("time")) {
            metadata.put("timestamp", rowSignals.get("time"));
        }
        return metadata;
    }

    /**
     * Converts CSV text cells into typed Java values so MVEL numeric & boolean comparisons behave accurately.
     */
    static Object coerceCellValue(String raw) {
        if (raw == null) {
            return null;
        }
        String trimmed = raw.trim();
        if (trimmed.isEmpty()) {
            return null;
        }
        if ("true".equalsIgnoreCase(trimmed)) {
            return Boolean.TRUE;
        }
        if ("false".equalsIgnoreCase(trimmed)) {
            return Boolean.FALSE;
        }
        char first = trimmed.charAt(0);
        if ((first >= '0' && first <= '9') || first == '-' || first == '+' || first == '.') {
            try {
                double parsed = Double.parseDouble(trimmed);
                if (!Double.isNaN(parsed) && !Double.isInfinite(parsed)) {
                    return parsed;
                }
            } catch (NumberFormatException ignored) {
                // Keep as string (e.g., ISO timestamp 2026-12-01T10:00:00Z)
            }
        }
        return trimmed;
    }

    /**
     * RFC 4180 compliant CSV parser supporting quoted fields, embedded commas/newlines, and escaped quotes.
     */
    static List<List<String>> parseCsvRecords(Reader inputReader) throws IOException {
        Reader reader = inputReader.markSupported() ? inputReader : new BufferedReader(inputReader);
        List<List<String>> records = new ArrayList<>();
        List<String> currentRow = new ArrayList<>();
        StringBuilder currentCell = new StringBuilder();

        boolean inQuotes = false;
        boolean cellStarted = false;
        int ch;

        while ((ch = reader.read()) != -1) {
            char c = (char) ch;
            if (inQuotes) {
                if (c == '"') {
                    reader.mark(1);
                    int next = reader.read();
                    if (next == '"') {
                        currentCell.append('"');
                    } else {
                        inQuotes = false;
                        if (next != -1) {
                            // Process next char in non-quoted state
                            char nc = (char) next;
                            if (nc == ',') {
                                currentRow.add(currentCell.toString());
                                currentCell.setLength(0);
                                cellStarted = true;
                            } else if (nc == '\r' || nc == '\n') {
                                if (nc == '\r') {
                                    reader.mark(1);
                                    int lf = reader.read();
                                    if (lf != '\n' && lf != -1) {
                                        reader.reset();
                                    }
                                }
                                currentRow.add(currentCell.toString());
                                records.add(currentRow);
                                currentRow = new ArrayList<>();
                                currentCell.setLength(0);
                                cellStarted = false;
                            } else {
                                currentCell.append(nc);
                            }
                        }
                    }
                } else {
                    currentCell.append(c);
                }
            } else {
                if (c == '"' && currentCell.isEmpty()) {
                    inQuotes = true;
                    cellStarted = true;
                } else if (c == ',') {
                    currentRow.add(currentCell.toString());
                    currentCell.setLength(0);
                    cellStarted = true;
                } else if (c == '\r' || c == '\n') {
                    if (c == '\r') {
                        reader.mark(1);
                        int lf = reader.read();
                        if (lf != '\n' && lf != -1) {
                            reader.reset();
                        }
                    }
                    if (!currentRow.isEmpty() || !currentCell.isEmpty() || cellStarted) {
                        currentRow.add(currentCell.toString());
                        records.add(currentRow);
                        currentRow = new ArrayList<>();
                        currentCell.setLength(0);
                        cellStarted = false;
                    }
                } else {
                    currentCell.append(c);
                    cellStarted = true;
                }
            }
        }

        if (!currentRow.isEmpty() || !currentCell.isEmpty() || cellStarted) {
            currentRow.add(currentCell.toString());
            records.add(currentRow);
        }

        return records;
    }

    private static boolean isBlankRow(List<String> cells) {
        if (cells.isEmpty()) {
            return true;
        }
        for (String cell : cells) {
            if (cell != null && !cell.isBlank()) {
                return false;
            }
        }
        return true;
    }

    private static void writeCsvRow(List<String> cells, Writer writer) throws IOException {
        for (int i = 0; i < cells.size(); i++) {
            if (i > 0) {
                writer.write(',');
            }
            writer.write(escapeCsvCell(cells.get(i)));
        }
        writer.write("\r\n");
    }

    private static String escapeCsvCell(String raw) {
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
}
