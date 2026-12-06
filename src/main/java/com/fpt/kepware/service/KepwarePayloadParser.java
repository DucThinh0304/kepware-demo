package com.fpt.kepware.service;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

/**
 * Parses Kepware IoT Gateway standard (narrow) MQTT JSON payloads:
 * {"timestamp": 1700000000000, "values": [{"id": "Channel.Device.Group.Tag", "v": 42, "q": true, "t": 1700000000000}]}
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

    public record TagReading(String tagName, Object value, boolean goodQuality, long timestampMs) {
    }

    public record ParsedPayload(long batchTimestampMs, Map<DeviceKey, List<TagReading>> readingsByDevice) {
    }

    public ParsedPayload parse(String rawJson) {
        JsonNode root;
        try {
            root = objectMapper.readTree(rawJson);
        } catch (JsonProcessingException e) {
            throw new IllegalArgumentException("Invalid Kepware MQTT JSON payload", e);
        }

        long batchTimestamp = root.path("timestamp").asLong(System.currentTimeMillis());
        JsonNode valuesNode = root.path("values");
        Map<DeviceKey, List<TagReading>> byDevice = new LinkedHashMap<>();

        if (!valuesNode.isArray()) {
            log.warn("Kepware MQTT payload has no 'values' array: {}", rawJson);
            return new ParsedPayload(batchTimestamp, byDevice);
        }

        for (JsonNode item : valuesNode) {
            String id = item.path("id").asText(null);
            if (id == null || id.isBlank()) {
                continue;
            }
            String[] parts = id.split("\\.");
            if (parts.length < 3) {
                log.warn("Skipping tag id with unexpected format (expected Channel.Device.[Group.]Tag): {}", id);
                continue;
            }

            DeviceKey deviceKey = new DeviceKey(parts[0], parts[1]);
            String tagName = parts[parts.length - 1];
            long itemTimestamp = item.path("t").asLong(batchTimestamp);

            // Bad quality is forwarded (value=null) so the snapshot cache drops the stale last-known value.
            if (!item.path("q").asBoolean(true)) {
                log.debug("Bad-quality reading for tag {}", id);
                byDevice.computeIfAbsent(deviceKey, k -> new ArrayList<>())
                        .add(new TagReading(tagName, null, false, itemTimestamp));
                continue;
            }

            JsonNode valueNode = item.get("v");
            if (valueNode == null || valueNode.isNull()) {
                log.debug("Skipping null value for tag {}", id);
                continue;
            }

            byDevice.computeIfAbsent(deviceKey, k -> new ArrayList<>())
                    .add(new TagReading(tagName, extractValue(valueNode), true, itemTimestamp));
        }

        return new ParsedPayload(batchTimestamp, byDevice);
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
