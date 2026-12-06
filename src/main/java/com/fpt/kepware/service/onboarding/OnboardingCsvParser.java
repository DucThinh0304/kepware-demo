package com.fpt.kepware.service.onboarding;

import java.io.IOException;
import java.io.Reader;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

import com.fpt.kepware.dto.PublishMode;
import com.fpt.kepware.dto.onboarding.DeviceOnboardingRequest;
import com.fpt.kepware.service.alert.CsvCodec;

import org.springframework.stereotype.Component;

/**
 * Parses client-friendly device onboarding CSV files (supporting both delimited single-row monitors
 * and repeated rows sharing the same {@code serial_number}).
 */
@Component
public class OnboardingCsvParser {

    public record ParsedDeviceRow(
            String serialNumber,
            String deviceType,
            String deviceName,
            String deviceAddress,
            PublishMode publishMode,
            boolean selectAllMonitors,
            List<String> monitors,
            int firstRowNumber
    ) {
    }

    public record ParseError(
            int rowNumber,
            String serialNumber,
            String deviceType,
            String deviceName,
            String message
    ) {
    }

    public record ParseOutcome(
            int totalCsvRows,
            List<ParsedDeviceRow> devices,
            List<ParseError> errors
    ) {
    }

    private static final class DeviceAccumulator {
        final String serialNumber;
        final String deviceType;
        String deviceName;
        String deviceAddress;
        PublishMode publishMode;
        boolean selectAllMonitors;
        final Set<String> monitors = new LinkedHashSet<>();
        final int firstRowNumber;
        String conflictError;

        DeviceAccumulator(
                String serialNumber,
                String deviceType,
                String deviceName,
                String deviceAddress,
                PublishMode publishMode,
                int firstRowNumber) {
            this.serialNumber = serialNumber;
            this.deviceType = deviceType;
            this.deviceName = deviceName;
            this.deviceAddress = deviceAddress;
            this.publishMode = publishMode;
            this.firstRowNumber = firstRowNumber;
        }
    }

    public ParseOutcome parse(Reader reader) throws IOException {
        List<List<String>> records = CsvCodec.parseCsvRecords(reader);
        if (records.isEmpty()) {
            throw new IllegalArgumentException("Uploaded CSV file is empty (missing header row)");
        }

        Map<String, Integer> headerIndex = buildHeaderIndex(records.getFirst());
        if (headerIndex.isEmpty()) {
            throw new IllegalArgumentException("Uploaded CSV header row is empty");
        }
        validateRequiredHeaders(headerIndex);

        int totalCsvRows = 0;
        Map<String, DeviceAccumulator> accumulators = new LinkedHashMap<>();
        List<ParseError> errors = new ArrayList<>();

        for (int i = 1; i < records.size(); i++) {
            List<String> row = records.get(i);
            if (CsvCodec.isBlankRow(row)) {
                continue;
            }
            totalCsvRows++;
            int rowNumber = i + 1;

            String deviceType = trimToNull(cell(row, headerIndex, "devicetype", "type", "assettype"));
            String serialNumber = trimToNull(cell(row, headerIndex, "serialnumber", "serial", "sn"));
            String deviceName = trimToNull(cell(row, headerIndex, "devicename", "name", "assetname"));
            String rawMonitors = trimToNull(cell(row, headerIndex,
                    "monitors", "monitor", "metrics", "metric", "signals", "signal", "watch", "monitoredmetrics"));
            String deviceAddress = trimToNull(cell(row, headerIndex,
                    "deviceaddress", "ipaddress", "ip", "endpoint", "deviceid"));
            String rawPublishMode = trimToNull(cell(row, headerIndex, "publishmode", "mode"));

            if (serialNumber == null) {
                errors.add(new ParseError(rowNumber, null, deviceType, deviceName,
                        "Row " + rowNumber + ": missing required field 'serial_number'"));
                continue;
            }
            if (deviceType == null) {
                errors.add(new ParseError(rowNumber, serialNumber, null, deviceName,
                        "Row " + rowNumber + ": missing required field 'device_type'"));
                continue;
            }
            if (deviceName == null) {
                errors.add(new ParseError(rowNumber, serialNumber, deviceType, null,
                        "Row " + rowNumber + ": missing required field 'device_name'"));
                continue;
            }

            PublishMode publishMode;
            try {
                publishMode = parsePublishMode(rawPublishMode);
            } catch (IllegalArgumentException e) {
                errors.add(new ParseError(rowNumber, serialNumber, deviceType, deviceName,
                        "Row " + rowNumber + ": " + e.getMessage()));
                continue;
            }

            String serialKey = serialNumber.toLowerCase(Locale.ROOT);
            DeviceAccumulator acc = accumulators.get(serialKey);
            if (acc == null) {
                acc = new DeviceAccumulator(serialNumber, deviceType, deviceName, deviceAddress, publishMode, rowNumber);
                accumulators.put(serialKey, acc);
            } else if (acc.conflictError == null) {
                if (!acc.deviceType.equalsIgnoreCase(deviceType)) {
                    acc.conflictError = "Row " + rowNumber + ": conflicting device_type '" + deviceType
                            + "' for serial_number '" + serialNumber + "' (previously '" + acc.deviceType + "')";
                    continue;
                }
                if (deviceAddress != null) {
                    if (acc.deviceAddress == null) {
                        acc.deviceAddress = deviceAddress;
                    } else if (!acc.deviceAddress.equals(deviceAddress)) {
                        acc.conflictError = "Row " + rowNumber + ": conflicting device_address '" + deviceAddress
                                + "' for serial_number '" + serialNumber + "' (previously '" + acc.deviceAddress + "')";
                        continue;
                    }
                }
                if (publishMode != null) {
                    if (acc.publishMode == null) {
                        acc.publishMode = publishMode;
                    } else if (acc.publishMode != publishMode) {
                        acc.conflictError = "Row " + rowNumber + ": conflicting publish_mode '" + publishMode
                                + "' for serial_number '" + serialNumber + "' (previously '" + acc.publishMode + "')";
                        continue;
                    }
                }
                // Keep latest non-blank display name if updated on a repeated row
                acc.deviceName = deviceName;
            } else {
                continue;
            }

            if (rawMonitors == null || "all".equalsIgnoreCase(rawMonitors) || "*".equals(rawMonitors)) {
                acc.selectAllMonitors = true;
            } else {
                List<String> parsedTokens = splitMonitors(rawMonitors);
                if (parsedTokens.isEmpty()) {
                    acc.selectAllMonitors = true;
                } else {
                    for (String token : parsedTokens) {
                        if ("all".equalsIgnoreCase(token) || "*".equals(token)) {
                            acc.selectAllMonitors = true;
                        } else {
                            acc.monitors.add(token);
                        }
                    }
                }
            }
        }

        return buildOutcome(totalCsvRows, accumulators, errors);
    }

    /**
     * Normalizes JSON REST onboarding payloads using the exact same validation, wildcard
     * ({@code ALL}/{@code *}/empty) monitor handling, and repeated-{@code serialNumber} merge rules
     * as CSV imports.
     */
    public ParseOutcome normalizeRequests(List<DeviceOnboardingRequest> requests) {
        if (requests == null || requests.isEmpty()) {
            throw new IllegalArgumentException("devices list must not be empty");
        }

        int totalItems = 0;
        Map<String, DeviceAccumulator> accumulators = new LinkedHashMap<>();
        List<ParseError> errors = new ArrayList<>();

        for (int i = 0; i < requests.size(); i++) {
            DeviceOnboardingRequest req = requests.get(i);
            totalItems++;
            int itemNumber = i + 1;

            if (req == null) {
                errors.add(new ParseError(itemNumber, null, null, null,
                        "Item " + itemNumber + ": device entry must not be null"));
                continue;
            }

            String deviceType = trimToNull(req.deviceType());
            String serialNumber = trimToNull(req.serialNumber());
            String deviceName = trimToNull(req.deviceName());
            String deviceAddress = trimToNull(req.deviceAddress());
            PublishMode publishMode = req.publishMode();

            if (serialNumber == null) {
                errors.add(new ParseError(itemNumber, null, deviceType, deviceName,
                        "Item " + itemNumber + ": missing required field 'serialNumber'"));
                continue;
            }
            if (deviceType == null) {
                errors.add(new ParseError(itemNumber, serialNumber, null, deviceName,
                        "Item " + itemNumber + ": missing required field 'deviceType'"));
                continue;
            }
            if (deviceName == null) {
                errors.add(new ParseError(itemNumber, serialNumber, deviceType, null,
                        "Item " + itemNumber + ": missing required field 'deviceName'"));
                continue;
            }

            DeviceAccumulator acc = accumulateDevice(
                    accumulators, "Item " + itemNumber, itemNumber,
                    serialNumber, deviceType, deviceName, deviceAddress, publishMode);
            if (acc == null) {
                continue;
            }

            List<String> rawMonitors = req.monitors();
            if (rawMonitors == null || rawMonitors.isEmpty()) {
                acc.selectAllMonitors = true;
            } else {
                boolean addedAny = false;
                for (String rawEntry : rawMonitors) {
                    String trimmedEntry = trimToNull(rawEntry);
                    if (trimmedEntry == null) {
                        continue;
                    }
                    if ("all".equalsIgnoreCase(trimmedEntry) || "*".equals(trimmedEntry)) {
                        acc.selectAllMonitors = true;
                        addedAny = true;
                    } else {
                        for (String token : splitMonitors(trimmedEntry)) {
                            if ("all".equalsIgnoreCase(token) || "*".equals(token)) {
                                acc.selectAllMonitors = true;
                            } else {
                                acc.monitors.add(token);
                            }
                            addedAny = true;
                        }
                    }
                }
                if (!addedAny) {
                    acc.selectAllMonitors = true;
                }
            }
        }

        return buildOutcome(totalItems, accumulators, errors);
    }

    private static DeviceAccumulator accumulateDevice(
            Map<String, DeviceAccumulator> accumulators,
            String label,
            int rowNumber,
            String serialNumber,
            String deviceType,
            String deviceName,
            String deviceAddress,
            PublishMode publishMode) {
        String serialKey = serialNumber.toLowerCase(Locale.ROOT);
        DeviceAccumulator acc = accumulators.get(serialKey);
        if (acc == null) {
            acc = new DeviceAccumulator(serialNumber, deviceType, deviceName, deviceAddress, publishMode, rowNumber);
            accumulators.put(serialKey, acc);
            return acc;
        }
        if (acc.conflictError != null) {
            return null;
        }
        if (!acc.deviceType.equalsIgnoreCase(deviceType)) {
            acc.conflictError = label + ": conflicting device_type '" + deviceType
                    + "' for serial_number '" + serialNumber + "' (previously '" + acc.deviceType + "')";
            return null;
        }
        if (deviceAddress != null) {
            if (acc.deviceAddress == null) {
                acc.deviceAddress = deviceAddress;
            } else if (!acc.deviceAddress.equals(deviceAddress)) {
                acc.conflictError = label + ": conflicting device_address '" + deviceAddress
                        + "' for serial_number '" + serialNumber + "' (previously '" + acc.deviceAddress + "')";
                return null;
            }
        }
        if (publishMode != null) {
            if (acc.publishMode == null) {
                acc.publishMode = publishMode;
            } else if (acc.publishMode != publishMode) {
                acc.conflictError = label + ": conflicting publish_mode '" + publishMode
                        + "' for serial_number '" + serialNumber + "' (previously '" + acc.publishMode + "')";
                return null;
            }
        }
        acc.deviceName = deviceName;
        return acc;
    }

    private static ParseOutcome buildOutcome(
            int totalRows,
            Map<String, DeviceAccumulator> accumulators,
            List<ParseError> errors) {
        List<ParsedDeviceRow> devices = new ArrayList<>();
        for (DeviceAccumulator acc : accumulators.values()) {
            if (acc.conflictError != null) {
                errors.add(new ParseError(acc.firstRowNumber, acc.serialNumber, acc.deviceType,
                        acc.deviceName, acc.conflictError));
                continue;
            }
            devices.add(new ParsedDeviceRow(
                    acc.serialNumber,
                    acc.deviceType,
                    acc.deviceName,
                    acc.deviceAddress,
                    acc.publishMode,
                    acc.selectAllMonitors,
                    List.copyOf(acc.monitors),
                    acc.firstRowNumber));
        }

        return new ParseOutcome(totalRows, List.copyOf(devices), List.copyOf(errors));
    }

    private static void validateRequiredHeaders(Map<String, Integer> headerIndex) {
        List<String> missing = new ArrayList<>();
        if (!hasAny(headerIndex, "devicetype", "type", "assettype")) {
            missing.add("device_type");
        }
        if (!hasAny(headerIndex, "serialnumber", "serial", "sn")) {
            missing.add("serial_number");
        }
        if (!hasAny(headerIndex, "devicename", "name", "assetname")) {
            missing.add("device_name");
        }
        if (!missing.isEmpty()) {
            throw new IllegalArgumentException(
                    "CSV is missing required header column(s): " + String.join(", ", missing)
                            + " (expected: device_type, serial_number, device_name, monitors)");
        }
    }

    private static boolean hasAny(Map<String, Integer> headerIndex, String... aliases) {
        for (String alias : aliases) {
            if (headerIndex.containsKey(alias)) {
                return true;
            }
        }
        return false;
    }

    private static Map<String, Integer> buildHeaderIndex(List<String> headers) {
        Map<String, Integer> index = new HashMap<>(headers.size());
        for (int i = 0; i < headers.size(); i++) {
            String raw = headers.get(i);
            if (i == 0) {
                raw = CsvCodec.stripBom(raw);
            }
            String normalized = normalizeHeader(raw);
            if (!normalized.isEmpty()) {
                index.putIfAbsent(normalized, i);
            }
        }
        return index;
    }

    private static String normalizeHeader(String raw) {
        if (raw == null) {
            return "";
        }
        return raw.trim()
                .toLowerCase(Locale.ROOT)
                .replace("_", "")
                .replace("-", "")
                .replace(" ", "");
    }

    private static String cell(List<String> row, Map<String, Integer> headerIndex, String... aliases) {
        for (String alias : aliases) {
            Integer idx = headerIndex.get(alias);
            if (idx != null && idx < row.size()) {
                return row.get(idx);
            }
        }
        return null;
    }

    private static PublishMode parsePublishMode(String raw) {
        if (raw == null) {
            return null;
        }
        String normalized = raw.trim().toUpperCase(Locale.ROOT).replace('-', '_').replace(' ', '_');
        try {
            return PublishMode.valueOf(normalized);
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException(
                    "invalid publish_mode '" + raw + "' (expected CYCLE or ON_CHANGE)");
        }
    }

    private static List<String> splitMonitors(String raw) {
        String[] parts = raw.split("[;|,]");
        List<String> tokens = new ArrayList<>(parts.length);
        for (String part : parts) {
            String trimmed = part.trim();
            if (!trimmed.isEmpty()) {
                tokens.add(trimmed);
            }
        }
        return tokens;
    }

    private static String trimToNull(String raw) {
        if (raw == null) {
            return null;
        }
        String trimmed = raw.trim();
        return trimmed.isEmpty() ? null : trimmed;
    }
}
