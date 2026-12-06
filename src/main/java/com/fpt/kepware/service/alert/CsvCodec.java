package com.fpt.kepware.service.alert;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.Reader;
import java.io.Writer;
import java.util.ArrayList;
import java.util.List;

/**
 * Shared RFC 4180 CSV parser and writer supporting quoted fields, embedded commas/newlines,
 * escaped double-quotes, and UTF-8 BOM stripping.
 */
public final class CsvCodec {

    private CsvCodec() {
    }

    public static String stripBom(String headerCell) {
        if (headerCell == null) {
            return "";
        }
        return headerCell.startsWith("\uFEFF") ? headerCell.substring(1) : headerCell;
    }

    /**
     * RFC 4180 compliant CSV parser supporting quoted fields, embedded commas/newlines, and escaped quotes.
     */
    public static List<List<String>> parseCsvRecords(Reader inputReader) throws IOException {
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

    public static boolean isBlankRow(List<String> cells) {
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

    public static void writeCsvRow(List<String> cells, Writer writer) throws IOException {
        for (int i = 0; i < cells.size(); i++) {
            if (i > 0) {
                writer.write(',');
            }
            writer.write(escapeCsvCell(cells.get(i)));
        }
        writer.write("\r\n");
    }

    public static String escapeCsvCell(String raw) {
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
