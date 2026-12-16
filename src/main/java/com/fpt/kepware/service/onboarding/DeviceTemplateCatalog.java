package com.fpt.kepware.service.onboarding;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Stream;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fpt.kepware.config.OnboardingProperties;
import com.fpt.kepware.dto.PublishMode;
import com.fpt.kepware.dto.onboarding.DeviceTemplate;
import com.fpt.kepware.dto.onboarding.MetricTemplate;

import jakarta.annotation.PostConstruct;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.core.io.ClassPathResource;
import org.springframework.stereotype.Component;

/**
 * Registry of device-type provisioning templates loaded from classpath defaults and
 * optional external JSON overrides in {@code onboarding.templates-directory}.
 *
 * <p>Resolves business CSV rows ({@code device_type}, {@code serial_number}, {@code device_name},
 * {@code monitors}) into concrete Kepware driver/tag/IoT specs under the 1:1 channel-to-device
 * convention ({@code channelName = sanitized serial_number}).
 */
@Component
public class DeviceTemplateCatalog {

    private static final Logger log = LoggerFactory.getLogger(DeviceTemplateCatalog.class);
    private static final String DEFAULT_TEMPLATES_RESOURCE = "device-templates/default-templates.json";
    private static final String SIMULATOR_DRIVER = "Simulator";
    private static final TypeReference<List<DeviceTemplate>> TEMPLATE_LIST_TYPE = new TypeReference<>() {
    };

    private final OnboardingProperties props;
    private final ObjectMapper objectMapper;
    private final ConcurrentHashMap<String, DeviceTemplate> templates = new ConcurrentHashMap<>();

    public record ResolvedMetric(
            String metricName,
            String kepwareTagName,
            String kepwareAddress,
            int dataType,
            int readWriteAccess,
            int scanRateMs,
            double deadbandPercent,
            String unit,
            String description,
            boolean fallbackUsed
    ) {
    }

    public record ResolvedDeviceSpec(
            String serialNumber,
            String deviceType,
            String deviceName,
            String kepwareChannel,
            String kepwareDevice,
            String kepwareTagGroup,
            String driver,
            int deviceModel,
            String deviceId,
            PublishMode publishMode,
            List<ResolvedMetric> metrics,
            List<String> warnings
    ) {
    }

    public DeviceTemplateCatalog(OnboardingProperties props, ObjectMapper objectMapper) {
        this.props = props;
        this.objectMapper = objectMapper;
    }

    @PostConstruct
    public void loadTemplates() {
        templates.clear();
        loadClasspathDefaults();
        loadExternalDirectoryOverrides();
        log.info("Loaded {} device onboarding template(s)", templates.size());
    }

    public List<DeviceTemplate> listTemplates() {
        return templates.values().stream()
                .sorted(Comparator.comparing(DeviceTemplate::deviceType, String.CASE_INSENSITIVE_ORDER))
                .toList();
    }

    public Optional<DeviceTemplate> findTemplate(String deviceType) {
        if (deviceType == null || deviceType.isBlank()) {
            return Optional.empty();
        }
        return Optional.ofNullable(templates.get(normalizeKey(deviceType)));
    }

    /**
     * Registers or updates a device type template in memory and persists it as JSON in
     * {@code onboarding.templates-directory}.
     */
    public DeviceTemplate saveTemplate(String pathDeviceType, DeviceTemplate template) {
        String effectiveType = (pathDeviceType != null && !pathDeviceType.isBlank())
                ? pathDeviceType.trim()
                : template.deviceType().trim();
        DeviceTemplate normalized = new DeviceTemplate(
                effectiveType,
                template.description(),
                template.driver().trim(),
                template.deviceModel(),
                template.requiresDeviceAddress(),
                template.defaultTagGroup(),
                template.defaultPublishMode(),
                template.defaultScanRateMs(),
                template.metrics(),
                template.deviceScanMode(),
                template.deviceScanRateMs(),
                template.sendEveryScan());

        templates.put(normalizeKey(effectiveType), normalized);
        persistExternalTemplate(normalized);
        return normalized;
    }

    /**
     * Resolves a parsed client CSV device record into a complete Kepware 1:1 provisioning specification.
     */
    public ResolvedDeviceSpec resolve(
            OnboardingCsvParser.ParsedDeviceRow row,
            String existingKepwareChannel,
            String existingKepwareDevice) {
        List<String> warnings = new ArrayList<>();

        String kepwareChannel;
        if (existingKepwareChannel != null && !existingKepwareChannel.isBlank()) {
            kepwareChannel = existingKepwareChannel;
        } else {
            kepwareChannel = sanitizeKepwareIdentifier(row.serialNumber(), "CH");
            if (!kepwareChannel.equals(row.serialNumber())) {
                warnings.add("Sanitized serial_number '" + row.serialNumber()
                        + "' to Kepware channel name '" + kepwareChannel + "'");
            }
        }

        String kepwareDevice;
        if (existingKepwareDevice != null && !existingKepwareDevice.isBlank()) {
            kepwareDevice = existingKepwareDevice;
        } else {
            kepwareDevice = sanitizeKepwareIdentifier(row.deviceName(), kepwareChannel);
            if (!kepwareDevice.equals(row.deviceName())) {
                warnings.add("Sanitized device_name '" + row.deviceName()
                        + "' to Kepware device name '" + kepwareDevice + "'");
            }
        }

        Optional<DeviceTemplate> maybeTemplate = findTemplate(row.deviceType());
        if (maybeTemplate.isEmpty()) {
            if (!props.allowSimulatorFallback()) {
                throw new IllegalArgumentException(
                        "Unknown device_type '" + row.deviceType()
                                + "' and Simulator fallback is disabled (onboarding.allow-simulator-fallback=false)");
            }
            warnings.add("Unknown device_type '" + row.deviceType() + "'; using Simulator fallback driver");
            return buildFallbackSpec(row, kepwareChannel, kepwareDevice, warnings);
        }

        DeviceTemplate template = maybeTemplate.get();
        if (template.requiresDeviceAddress()
                && (row.deviceAddress() == null || row.deviceAddress().isBlank())) {
            throw new IllegalArgumentException(
                    "device_type '" + template.deviceType() + "' (driver '" + template.driver()
                            + "') requires a non-blank 'device_address' column in CSV");
        }

        String deviceId = (row.deviceAddress() != null && !row.deviceAddress().isBlank())
                ? row.deviceAddress().trim()
                : "1"; // 1:1 channel-to-device guarantees no deviceId collision inside Simulator channel

        PublishMode publishMode = row.publishMode() != null
                ? row.publishMode()
                : (template.defaultPublishMode() != null ? template.defaultPublishMode() : props.defaultPublishMode());

        String tagGroup = (template.defaultTagGroup() != null && !template.defaultTagGroup().isBlank())
                ? template.defaultTagGroup()
                : props.defaultTagGroup();

        Map<String, Map.Entry<String, MetricTemplate>> templateMetricsByLower = new LinkedHashMap<>();
        for (Map.Entry<String, MetricTemplate> entry : template.metrics().entrySet()) {
            templateMetricsByLower.put(normalizeKey(entry.getKey()), entry);
        }

        List<String> requestedMonitors = row.selectAllMonitors()
                ? new ArrayList<>(template.metrics().keySet())
                : row.monitors();

        if (requestedMonitors.isEmpty()) {
            throw new IllegalArgumentException(
                    "No monitors specified for serial_number '" + row.serialNumber()
                            + "' and template '" + template.deviceType() + "' defines no default metrics");
        }

        List<ResolvedMetric> resolvedMetrics = new ArrayList<>(requestedMonitors.size());
        int fallbackRegisterIndex = 0;
        for (String requested : requestedMonitors) {
            Map.Entry<String, MetricTemplate> match = templateMetricsByLower.get(normalizeKey(requested));
            if (match != null) {
                String canonicalMetric = match.getKey();
                MetricTemplate mt = match.getValue();
                String tagName = sanitizeKepwareIdentifier(mt.resolvedTagName(canonicalMetric), "Tag");
                int scanRate = mt.scanRateMs() != null ? mt.scanRateMs() : template.defaultScanRateMs();
                resolvedMetrics.add(new ResolvedMetric(
                        canonicalMetric,
                        tagName,
                        mt.address(),
                        mt.dataType(),
                        mt.readWriteAccess(),
                        scanRate,
                        mt.deadbandPercent(),
                        mt.unit(),
                        mt.description(),
                        false));
            } else {
                boolean isSimulatorTemplate = SIMULATOR_DRIVER.equalsIgnoreCase(template.driver());
                if (!props.allowSimulatorFallback() || !isSimulatorTemplate) {
                    throw new IllegalArgumentException(
                            "Metric '" + requested + "' is not defined in template '" + template.deviceType()
                                    + "' (available: " + template.metrics().keySet() + ")");
                }
                String tagName = sanitizeKepwareIdentifier(requested, "Tag");
                String simAddress = "R" + (fallbackRegisterIndex++);
                warnings.add("Metric '" + requested + "' not in template '" + template.deviceType()
                        + "'; assigned Simulator fallback address " + simAddress);
                resolvedMetrics.add(new ResolvedMetric(
                        requested.trim(),
                        tagName,
                        simAddress,
                        8,
                        1,
                        template.defaultScanRateMs(),
                        0.0,
                        null,
                        "Auto-generated Simulator fallback metric",
                        true));
            }
        }

        return new ResolvedDeviceSpec(
                row.serialNumber(),
                template.deviceType(),
                row.deviceName(),
                kepwareChannel,
                kepwareDevice,
                tagGroup,
                template.driver(),
                template.deviceModel(),
                deviceId,
                publishMode,
                List.copyOf(resolvedMetrics),
                List.copyOf(warnings));
    }

    private ResolvedDeviceSpec buildFallbackSpec(
            OnboardingCsvParser.ParsedDeviceRow row,
            String kepwareChannel,
            String kepwareDevice,
            List<String> warnings) {
        if (row.selectAllMonitors() || row.monitors().isEmpty()) {
            throw new IllegalArgumentException(
                    "Unknown device_type '" + row.deviceType()
                            + "' requires explicit metric names in the 'monitors' column (cannot use ALL)");
        }

        String deviceId = (row.deviceAddress() != null && !row.deviceAddress().isBlank())
                ? row.deviceAddress().trim()
                : "1";
        PublishMode publishMode = row.publishMode() != null ? row.publishMode() : props.defaultPublishMode();

        List<ResolvedMetric> resolved = new ArrayList<>(row.monitors().size());
        int reg = 0;
        for (String metric : row.monitors()) {
            String tagName = sanitizeKepwareIdentifier(metric, "Tag");
            resolved.add(new ResolvedMetric(
                    metric.trim(),
                    tagName,
                    "R" + (reg++),
                    8,
                    1,
                    props.defaultScanRateMs(),
                    0.0,
                    null,
                    "Auto-generated Simulator fallback metric",
                    true));
        }

        return new ResolvedDeviceSpec(
                row.serialNumber(),
                row.deviceType(),
                row.deviceName(),
                kepwareChannel,
                kepwareDevice,
                props.defaultTagGroup(),
                SIMULATOR_DRIVER,
                0,
                deviceId,
                publishMode,
                List.copyOf(resolved),
                List.copyOf(warnings));
    }

    /**
     * Produces a Kepware-safe identifier containing only {@code [A-Za-z0-9_-]} (no dots or spaces,
     * and never starting with an underscore, which Kepware reserves for system tags/groups).
     */
    public static String sanitizeKepwareIdentifier(String raw, String prefixIfLeadingInvalid) {
        if (raw == null || raw.isBlank()) {
            return prefixIfLeadingInvalid;
        }
        String sanitized = raw.trim().replaceAll("[^A-Za-z0-9_-]+", "_");
        sanitized = sanitized.replaceAll("_+", "_");
        // Strip trailing underscores for readability, preserve internal ones
        while (sanitized.endsWith("_") && sanitized.length() > 1) {
            sanitized = sanitized.substring(0, sanitized.length() - 1);
        }
        if (sanitized.isEmpty() || sanitized.equals("_")) {
            return prefixIfLeadingInvalid;
        }
        char first = sanitized.charAt(0);
        if (first == '_' || first == '-') {
            sanitized = prefixIfLeadingInvalid + "_" + sanitized.substring(1);
        }
        return sanitized;
    }

    private void loadClasspathDefaults() {
        ClassPathResource resource = new ClassPathResource(DEFAULT_TEMPLATES_RESOURCE);
        if (!resource.exists()) {
            log.warn("Default device templates resource not found: {}", DEFAULT_TEMPLATES_RESOURCE);
            return;
        }
        try (InputStream in = resource.getInputStream()) {
            List<DeviceTemplate> defaults = objectMapper.readValue(in, TEMPLATE_LIST_TYPE);
            for (DeviceTemplate tpl : defaults) {
                templates.put(normalizeKey(tpl.deviceType()), tpl);
            }
        } catch (IOException e) {
            log.error("Failed to load default device templates from classpath: {}", e.getMessage(), e);
        }
    }

    private void loadExternalDirectoryOverrides() {
        Path dir = Path.of(props.templatesDirectory()).toAbsolutePath().normalize();
        if (!Files.isDirectory(dir)) {
            return;
        }
        try (Stream<Path> files = Files.list(dir)) {
            files.filter(Files::isRegularFile)
                    .filter(p -> p.getFileName().toString().toLowerCase(Locale.ROOT).endsWith(".json"))
                    .sorted()
                    .forEach(this::loadExternalTemplateFile);
        } catch (IOException e) {
            log.warn("Failed to scan external device templates directory {}: {}", dir, e.getMessage());
        }
    }

    private void loadExternalTemplateFile(Path file) {
        try {
            String raw = Files.readString(file, StandardCharsets.UTF_8).trim();
            if (raw.startsWith("[")) {
                List<DeviceTemplate> list = objectMapper.readValue(raw, TEMPLATE_LIST_TYPE);
                for (DeviceTemplate tpl : list) {
                    templates.put(normalizeKey(tpl.deviceType()), tpl);
                }
            } else if (raw.startsWith("{")) {
                DeviceTemplate single = objectMapper.readValue(raw, DeviceTemplate.class);
                templates.put(normalizeKey(single.deviceType()), single);
            }
        } catch (IOException e) {
            log.warn("Skipping invalid external device template {}: {}", file.getFileName(), e.getMessage());
        }
    }

    private void persistExternalTemplate(DeviceTemplate template) {
        try {
            Path dir = Path.of(props.templatesDirectory()).toAbsolutePath().normalize();
            Files.createDirectories(dir);
            String safeFileName = sanitizeKepwareIdentifier(template.deviceType(), "Template") + ".json";
            Path target = dir.resolve(safeFileName).normalize();
            if (!target.startsWith(dir)) {
                throw new IllegalArgumentException("Invalid template filename: " + safeFileName);
            }
            String json = objectMapper.writerWithDefaultPrettyPrinter().writeValueAsString(template);
            Files.writeString(target, json, StandardCharsets.UTF_8);
        } catch (IOException e) {
            log.warn("Failed to persist external device template '{}': {}", template.deviceType(), e.getMessage());
        }
    }

    private static String normalizeKey(String raw) {
        return raw.trim().toLowerCase(Locale.ROOT);
    }
}
