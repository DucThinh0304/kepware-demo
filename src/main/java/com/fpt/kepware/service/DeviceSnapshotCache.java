package com.fpt.kepware.service;

import java.time.Instant;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.ToIntFunction;

import com.fpt.kepware.dto.DeviceSnapshotResponse;
import com.fpt.kepware.service.KepwarePayloadParser.DeviceKey;
import com.fpt.kepware.service.KepwarePayloadParser.TagReading;

import org.springframework.stereotype.Component;

/**
 * Thread-safe Last-Known-Value (LKV) snapshot cache per device.
 *
 * In Kepware ON_CHANGE mode, MQTT payloads only contain the tag(s) that changed.
 * Merging incoming readings into this cache ensures every InfluxDB data point
 * contains the full set of tags (e.g., all 10 tags) for that device.
 */
@Component
public class DeviceSnapshotCache {

    private static final class DeviceState {
        private final Map<String, Object> tags = new TreeMap<>();
        private Instant lastUpdatedAt;

        synchronized MergeResult mergeAndCopyWithPrevious(List<TagReading> readings, Instant updatedAt) {
            Map<String, Object> previous = Collections.unmodifiableMap(new LinkedHashMap<>(tags));
            for (TagReading reading : readings) {
                tags.put(reading.tagName(), reading.value());
            }
            this.lastUpdatedAt = updatedAt;
            Map<String, Object> current = Collections.unmodifiableMap(new LinkedHashMap<>(tags));
            return new MergeResult(current, previous);
        }

        synchronized Snapshot copy() {
            return new Snapshot(Collections.unmodifiableMap(new LinkedHashMap<>(tags)), lastUpdatedAt);
        }
    }

    public record Snapshot(Map<String, Object> tags, Instant lastUpdatedAt) {
    }

    public record MergeResult(Map<String, Object> currentTags, Map<String, Object> previousTags) {
    }

    private final ConcurrentHashMap<DeviceKey, DeviceState> states = new ConcurrentHashMap<>();

    public Map<String, Object> mergeAndGetSnapshot(DeviceKey key, List<TagReading> readings, long timestampMs) {
        return mergeAndGetTransition(key, readings, timestampMs).currentTags();
    }

    public MergeResult mergeAndGetTransition(DeviceKey key, List<TagReading> readings, long timestampMs) {
        DeviceState state = states.computeIfAbsent(key, k -> new DeviceState());
        return state.mergeAndCopyWithPrevious(readings, Instant.ofEpochMilli(timestampMs));
    }

    public Optional<Snapshot> getSnapshot(DeviceKey key) {
        DeviceState state = states.get(key);
        return state == null ? Optional.empty() : Optional.of(state.copy());
    }

    public List<DeviceSnapshotResponse> getAllSnapshots(int expectedTags) {
        return getAllSnapshots(key -> expectedTags);
    }

    public List<DeviceSnapshotResponse> getAllSnapshots(ToIntFunction<DeviceKey> expectedTagsResolver) {
        return states.entrySet().stream()
                .map(entry -> {
                    DeviceKey key = entry.getKey();
                    Snapshot snapshot = entry.getValue().copy();
                    int expected = expectedTagsResolver.applyAsInt(key);
                    return new DeviceSnapshotResponse(
                            key.channel(),
                            key.device(),
                            snapshot.tags().size(),
                            expected,
                            snapshot.tags().size() >= expected,
                            snapshot.lastUpdatedAt(),
                            snapshot.tags());
                })
                .sorted((a, b) -> (a.channel() + "." + a.device()).compareTo(b.channel() + "." + b.device()))
                .toList();
    }

    public void clear() {
        states.clear();
    }
}
