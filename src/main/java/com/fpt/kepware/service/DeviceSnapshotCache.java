package com.fpt.kepware.service;

import java.time.Instant;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.ToIntFunction;

import com.fpt.kepware.dto.DeviceSnapshotResponse;
import com.fpt.kepware.service.KepwarePayloadParser.DeviceKey;
import com.fpt.kepware.service.KepwarePayloadParser.TagReading;

import org.springframework.context.annotation.Primary;
import org.springframework.stereotype.Component;

/**
 * Thread-safe Last-Known-Value (LKV) snapshot cache per device with newest-wins event-time ordering.
 *
 * <p>In Kepware ON_CHANGE mode, MQTT payloads only contain the tag(s) that changed.
 * Merging incoming readings into this cache ensures every InfluxDB data point
 * contains the full set of tags for that device, while per-tag event timestamps
 * prevent older replayed messages from overwriting newer live values.
 */
@Component
@Primary
public class DeviceSnapshotCache {

    private static final class DeviceState {
        private final Map<String, Object> tags = new TreeMap<>();
        private final Map<String, Long> tagTimestamps = new HashMap<>();
        private final Set<String> badQualityTags = new TreeSet<>();
        private Instant lastUpdatedAt;

        synchronized DeviceState copyState() {
            DeviceState copy = new DeviceState();
            copy.tags.putAll(this.tags);
            copy.tagTimestamps.putAll(this.tagTimestamps);
            copy.badQualityTags.addAll(this.badQualityTags);
            copy.lastUpdatedAt = this.lastUpdatedAt;
            return copy;
        }

        synchronized MergeResult mergeAndCopyWithPrevious(List<TagReading> readings, Instant updatedAt) {
            Map<String, Object> previous = Collections.unmodifiableMap(new LinkedHashMap<>(tags));
            boolean anyAccepted = false;
            for (TagReading reading : readings) {
                Long existingTs = tagTimestamps.get(reading.tagName());
                if (existingTs != null && reading.timestampMs() < existingTs) {
                    // Stale replay: never let an older reading overwrite a newer live value.
                    continue;
                }
                anyAccepted = true;
                tagTimestamps.put(reading.tagName(), reading.timestampMs());
                if (reading.goodQuality()) {
                    tags.put(reading.tagName(), reading.value());
                    badQualityTags.remove(reading.tagName());
                } else {
                    // Never carry a last-known value forward once the source reports it as bad.
                    tags.remove(reading.tagName());
                    badQualityTags.add(reading.tagName());
                }
            }
            if (updatedAt != null && (this.lastUpdatedAt == null || updatedAt.isAfter(this.lastUpdatedAt))) {
                this.lastUpdatedAt = updatedAt;
            }
            Map<String, Object> current = Collections.unmodifiableMap(new LinkedHashMap<>(tags));
            boolean staleReplay = !readings.isEmpty() && !anyAccepted;
            return new MergeResult(current, previous, Set.copyOf(badQualityTags), staleReplay);
        }

        synchronized void hydrate(Map<String, Object> tagValues, Instant timestamp) {
            long tsMs = timestamp != null ? timestamp.toEpochMilli() : 0L;
            for (Map.Entry<String, Object> entry : tagValues.entrySet()) {
                if (entry.getKey() == null || entry.getValue() == null) {
                    continue;
                }
                Long existingTs = tagTimestamps.get(entry.getKey());
                if (existingTs != null && tsMs < existingTs) {
                    continue;
                }
                tagTimestamps.put(entry.getKey(), tsMs);
                tags.put(entry.getKey(), entry.getValue());
                badQualityTags.remove(entry.getKey());
            }
            if (timestamp != null && (this.lastUpdatedAt == null || timestamp.isAfter(this.lastUpdatedAt))) {
                this.lastUpdatedAt = timestamp;
            }
        }

        synchronized Snapshot copy() {
            return new Snapshot(Collections.unmodifiableMap(new LinkedHashMap<>(tags)), lastUpdatedAt);
        }
    }

    public record Snapshot(Map<String, Object> tags, Instant lastUpdatedAt) {
    }

    /**
     * {@code badQualityTags} are known tags currently reported bad; they are absent from {@code currentTags}.
     * {@code staleReplay} is {@code true} when every incoming tag reading had an older event timestamp than the cache.
     */
    public record MergeResult(
            Map<String, Object> currentTags,
            Map<String, Object> previousTags,
            Set<String> badQualityTags,
            boolean staleReplay) {
        public MergeResult(Map<String, Object> currentTags, Map<String, Object> previousTags, Set<String> badQualityTags) {
            this(currentTags, previousTags, badQualityTags, false);
        }
    }

    private final ConcurrentHashMap<DeviceKey, DeviceState> states = new ConcurrentHashMap<>();

    /**
     * Transactional staging handle so a rolled-back ingest batch does not mutate the cache.
     * Call {@link #commit()} only after the enclosing database transaction commits.
     */
    public final class Stage {
        private final Map<DeviceKey, DeviceState> staged = new LinkedHashMap<>();

        public MergeResult mergeAndGetTransition(DeviceKey key, List<TagReading> readings, long timestampMs) {
            DeviceState state = staged.computeIfAbsent(key, k -> {
                DeviceState existing = states.get(k);
                return existing != null ? existing.copyState() : new DeviceState();
            });
            return state.mergeAndCopyWithPrevious(readings, Instant.ofEpochMilli(timestampMs));
        }

        public void commit() {
            staged.forEach(states::put);
            staged.clear();
        }
    }

    public Stage beginStage() {
        return new Stage();
    }

    public Map<String, Object> mergeAndGetSnapshot(DeviceKey key, List<TagReading> readings, long timestampMs) {
        return mergeAndGetTransition(key, readings, timestampMs).currentTags();
    }

    public MergeResult mergeAndGetTransition(DeviceKey key, List<TagReading> readings, long timestampMs) {
        DeviceState state = states.computeIfAbsent(key, k -> new DeviceState());
        return state.mergeAndCopyWithPrevious(readings, Instant.ofEpochMilli(timestampMs));
    }

    /** Hydrates cache on startup without overwriting any newer live readings that already arrived. */
    public void hydrate(DeviceKey key, Map<String, Object> tagValues, Instant timestamp) {
        if (key == null || tagValues == null || tagValues.isEmpty()) {
            return;
        }
        DeviceState state = states.computeIfAbsent(key, k -> new DeviceState());
        state.hydrate(tagValues, timestamp);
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

    public void remove(DeviceKey key) {
        if (key != null) {
            states.remove(key);
        }
    }

    public void clear() {
        states.clear();
    }
}
