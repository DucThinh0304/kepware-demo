package com.fpt.kepware.service;

import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

/**
 * Parses Kepware IoT Gateway standard (narrow) MQTT JSON payloads as well as
 * ThingWorx MQTT JSON payloads (values-by-name or properties/tags object),
 * preserving full backward compatibility.
 */
@Component
public class KepwarePayloadParser {

    private static final Logger log = LoggerFactory.getLogger(KepwarePayloadParser.class);

    private final ObjectMapper objectMapper;

    public KepwarePayloadParser(ObjectMapper objectMapper) {
        this.objectMapper = objectMapper;
    }

    public record DeviceKey(String channel, String device) {
        public String fullName() {
            return channel + "." + device;
        }
    }

    /**
     * One tag value. {@code itemId} is the payload's full Kepware tag path ({@code Channel.Device.Group.Tag})
     * when the payload carried one; the MQTT inbox stores it as the landing {@code item_id} so it matches
     * the DataLogger item name exactly. {@code null} when the payload only named the tag.
     */
    public record TagReading(String tagName, Object value, boolean goodQuality, long timestampMs, @Nullable String itemId) {
        public TagReading(String tagName, Object value, boolean goodQuality, long timestampMs) {
            this(tagName, value, goodQuality, timestampMs, null);
        }
    }

    public record ParsedPayload(long batchTimestampMs, Map<DeviceKey, List<TagReading>> readingsByDevice, boolean replayed) {
        public ParsedPayload(long batchTimestampMs, Map<DeviceKey, List<TagReading>> readingsByDevice) {
            this(batchTimestampMs, readingsByDevice, false);
        }
    }

    public ParsedPayload parse(String rawJson) {
        JsonNode root;
        try {
            root = objectMapper.readTree(rawJson);
        } catch (JsonProcessingException e) {
            throw new IllegalArgumentException("Invalid Kepware MQTT JSON payload", e);
        }
        if (root == null || !root.isObject()) {
            throw new IllegalArgumentException("Invalid Kepware MQTT JSON payload: expected JSON object");
        }

        long batchTimestamp = parseTimestampMs(root.get("timestamp"), System.currentTimeMillis());
        boolean replayed = root.path("replay").asBoolean(false);
        Map<DeviceKey, List<TagReading>> byDevice = new LinkedHashMap<>();

        JsonNode valuesNode = root.get("values");
        if (valuesNode != null && valuesNode.isArray()) {
            DeviceKey rootDevice = resolveRootDeviceKey(root);
            parseValuesArray(valuesNode, rootDevice, batchTimestamp, byDevice);
            return new ParsedPayload(batchTimestamp, byDevice, replayed);
        }

        JsonNode mapNode = root.has("properties") ? root.get("properties") : root.get("tags");
        if (mapNode != null && mapNode.isObject()) {
            DeviceKey rootDevice = resolveRootDeviceKey(root);
            if (rootDevice == null) {
                log.warn("ThingWorx MQTT payload has 'properties'/'tags' but no channel+device or thingName: {}", rawJson);
                return new ParsedPayload(batchTimestamp, byDevice, replayed);
            }
            parseObjectProperties(mapNode, rootDevice, batchTimestamp, byDevice);
            return new ParsedPayload(batchTimestamp, byDevice, replayed);
        }

        log.warn("Kepware/ThingWorx MQTT payload has neither 'values' array nor 'properties'/'tags' object: {}", rawJson);
        return new ParsedPayload(batchTimestamp, byDevice, replayed);
    }

    private void parseValuesArray(
            JsonNode valuesNode,
            DeviceKey rootDevice,
            long batchTimestamp,
            Map<DeviceKey, List<TagReading>> byDevice) {
        for (JsonNode item : valuesNode) {
            if (!item.isObject()) {
                continue;
            }
            DeviceKey deviceKey;
            String tagName;
            String itemId = null;
            String id = item.path("id").asText(null);
            if (id != null && !id.isBlank()) {
                itemId = id.trim();
                String[] parts = itemId.split("\\.");
                if (parts.length < 3) {
                    log.warn("Skipping tag id with unexpected format (expected Channel.Device.[Group.]Tag): {}", id);
                    continue;
                }
                deviceKey = new DeviceKey(parts[0], parts[1]);
                tagName = parts[parts.length - 1];
            } else {
                String name = textOf(item, "name", "tag");
                if (name == null || rootDevice == null) {
                    continue;
                }
                deviceKey = rootDevice;
                tagName = lastSegment(name);
            }

            long itemTimestamp = parseTimestampMs(firstPresent(item, "t", "timestamp"), batchTimestamp);
            boolean goodQuality = parseQuality(firstPresent(item, "q", "quality"));
            if (!goodQuality) {
                log.debug("Bad-quality reading for tag {}.{}", deviceKey.fullName(), tagName);
                byDevice.computeIfAbsent(deviceKey, k -> new ArrayList<>())
                        .add(new TagReading(tagName, null, false, itemTimestamp, itemId));
                continue;
            }

            JsonNode valueNode = firstPresent(item, "v", "value");
            if (valueNode == null || valueNode.isNull()) {
                log.debug("Skipping null value for tag {}.{}", deviceKey.fullName(), tagName);
                continue;
            }

            byDevice.computeIfAbsent(deviceKey, k -> new ArrayList<>())
                    .add(new TagReading(tagName, extractValue(valueNode), true, itemTimestamp, itemId));
        }
    }

    private void parseObjectProperties(
            JsonNode mapNode,
            DeviceKey deviceKey,
            long batchTimestamp,
            Map<DeviceKey, List<TagReading>> byDevice) {
        Iterator<String> fieldNames = mapNode.fieldNames();
        while (fieldNames.hasNext()) {
            String rawKey = fieldNames.next();
            String tagName = lastSegment(rawKey);
            if (tagName.isBlank()) {
                continue;
            }
            JsonNode propNode = mapNode.get(rawKey);
            if (propNode == null || propNode.isNull()) {
                continue;
            }
            if (propNode.isObject()) {
                long itemTs = parseTimestampMs(firstPresent(propNode, "t", "timestamp"), batchTimestamp);
                boolean goodQuality = parseQuality(firstPresent(propNode, "q", "quality"));
                if (!goodQuality) {
                    byDevice.computeIfAbsent(deviceKey, k -> new ArrayList<>())
                            .add(new TagReading(tagName, null, false, itemTs));
                    continue;
                }
                JsonNode valueNode = firstPresent(propNode, "v", "value");
                if (valueNode == null || valueNode.isNull()) {
                    continue;
                }
                byDevice.computeIfAbsent(deviceKey, k -> new ArrayList<>())
                        .add(new TagReading(tagName, extractValue(valueNode), true, itemTs));
            } else {
                byDevice.computeIfAbsent(deviceKey, k -> new ArrayList<>())
                        .add(new TagReading(tagName, extractValue(propNode), true, batchTimestamp));
            }
        }
    }

    private static DeviceKey resolveRootDeviceKey(JsonNode root) {
        String channel = textOf(root, "channel");
        String device = textOf(root, "device");
        if (channel != null && device != null) {
            return new DeviceKey(channel, device);
        }
        String thingName = textOf(root, "thingName");
        if (thingName != null) {
            int dot = thingName.indexOf('.');
            if (dot > 0 && dot < thingName.length() - 1) {
                return new DeviceKey(thingName.substring(0, dot).trim(), thingName.substring(dot + 1).trim());
            }
        }
        return null;
    }

    private static long parseTimestampMs(JsonNode node, long fallback) {
        if (node == null || node.isNull() || node.isMissingNode()) {
            return fallback;
        }
        if (node.isNumber()) {
            return node.asLong(fallback);
        }
        if (node.isTextual()) {
            String raw = node.textValue().trim();
            if (raw.isEmpty()) {
                return fallback;
            }
            try {
                return Long.parseLong(raw);
            } catch (NumberFormatException ignored) {
                try {
                    return Instant.parse(raw).toEpochMilli();
                } catch (DateTimeParseException e) {
                    return fallback;
                }
            }
        }
        return fallback;
    }

    private static boolean parseQuality(JsonNode node) {
        if (node == null || node.isNull() || node.isMissingNode()) {
            return true;
        }
        if (node.isBoolean()) {
            return node.booleanValue();
        }
        if (node.isNumber()) {
            return node.intValue() != 0;
        }
        if (node.isTextual()) {
            String text = node.textValue().trim().toUpperCase(Locale.ROOT);
            if ("BAD".equals(text) || "FALSE".equals(text) || "UNCERTAIN".equals(text) || "0".equals(text)) {
                return false;
            }
            return true;
        }
        return true;
    }

    private static JsonNode firstPresent(JsonNode obj, String... keys) {
        for (String key : keys) {
            JsonNode child = obj.get(key);
            if (child != null && !child.isMissingNode()) {
                return child;
            }
        }
        return null;
    }

    private static String textOf(JsonNode obj, String... keys) {
        for (String key : keys) {
            String text = obj.path(key).asText(null);
            if (text != null && !text.isBlank()) {
                return text.trim();
            }
        }
        return null;
    }

    private static String lastSegment(String rawName) {
        String trimmed = rawName.trim();
        int idx = trimmed.lastIndexOf('.');
        return idx >= 0 && idx < trimmed.length() - 1 ? trimmed.substring(idx + 1) : trimmed;
    }

    private static Object extractValue(JsonNode node) {
        if (node.isNumber()) {
            // Normalize numeric values to double so InfluxDB never hits integer-vs-float field type conflicts.
            return node.doubleValue();
        }
        if (node.isBoolean()) {
            return node.booleanValue();
        }
        if (node.isTextual()) {
            return node.textValue();
        }
        return node.toString();
    }
}
