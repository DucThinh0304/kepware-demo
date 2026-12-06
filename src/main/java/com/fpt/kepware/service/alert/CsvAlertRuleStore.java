package com.fpt.kepware.service.alert;

import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fpt.kepware.config.AlertProperties;
import com.fpt.kepware.dto.alert.AlertRule;
import com.fpt.kepware.dto.alert.AlertRuleCacheStatusResponse;
import com.fpt.kepware.dto.alert.AlertSeverity;
import com.fpt.kepware.dto.alert.ConditionGroup;
import com.fpt.kepware.dto.alert.RuleType;
import com.fpt.kepware.exception.AlertRuleException;

import jakarta.annotation.PostConstruct;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/**
 * Scans a configured directory of CSV rule files, validates and compiles each rule into MVEL ASTs,
 * maintains an immutable in-memory cache with lock-free reads and hot-reload, and supports atomic
 * CSV write-back for REST CRUD operations.
 */
@Component
public class CsvAlertRuleStore {

    private static final Logger log = LoggerFactory.getLogger(CsvAlertRuleStore.class);
    private static final long MAX_SEQUENTIAL_ID_BASE = 1_000_000_000L;
    private static final List<String> CANONICAL_HEADERS = List.of(
            "id", "name", "description", "channel_name", "asset_name",
            "rule_type", "severity", "condition_group_json", "mvel_expression",
            "message_template", "cooldown_seconds", "auto_resolve", "enabled",
            "created_at", "updated_at");

    private record AssetKey(String channelName, String assetName) {
    }

    private record RuleCacheSnapshot(
            Map<Long, AlertRule> byId,
            Map<AssetKey, List<AlertRule>> enabledByAsset,
            Instant lastScanAt,
            int filesScanned,
            List<String> loadedFiles,
            List<String> errors
    ) {
        static RuleCacheSnapshot empty() {
            return new RuleCacheSnapshot(Map.of(), Map.of(), null, 0, List.of(), List.of());
        }
    }

    private final AlertProperties alertProperties;
    private final RuleExpressionBuilder expressionBuilder;
    private final MvelRuleEngine mvelRuleEngine;
    private final ObjectMapper objectMapper;
    private final ApplicationEventPublisher eventPublisher;

    private final Object reloadLock = new Object();
    private final AtomicReference<RuleCacheSnapshot> cache = new AtomicReference<>(RuleCacheSnapshot.empty());
    private volatile String lastFingerprint = "";

    public CsvAlertRuleStore(
            AlertProperties alertProperties,
            RuleExpressionBuilder expressionBuilder,
            MvelRuleEngine mvelRuleEngine,
            ObjectMapper objectMapper,
            ApplicationEventPublisher eventPublisher) {
        this.alertProperties = alertProperties;
        this.expressionBuilder = expressionBuilder;
        this.mvelRuleEngine = mvelRuleEngine;
        this.objectMapper = objectMapper;
        this.eventPublisher = eventPublisher;
    }

    @PostConstruct
    public void init() {
        reloadInternal(false);
    }

    /**
     * Periodically checks CSV file metadata in the target folder and reloads only when files change.
     */
    @Scheduled(fixedDelayString = "${alerts.rules.scan-interval-ms:5000}")
    public void pollForChanges() {
        if (!alertProperties.enabled() || !alertProperties.rules().autoReloadEnabled()) {
            return;
        }
        synchronized (reloadLock) {
            Path root = resolveRootDirectory();
            if (!Files.isDirectory(root)) {
                return;
            }
            try {
                List<Path> csvFiles = discoverCsvFiles(root, alertProperties.rules().recursive());
                String currentFingerprint = computeFingerprint(root, csvFiles);
                if (!currentFingerprint.equals(lastFingerprint)) {
                    reloadInternal(true);
                }
            } catch (IOException e) {
                log.warn("Failed to poll alert rules directory {}: {}", root, e.getMessage());
            }
        }
    }

    /**
     * Unconditionally rescans all CSV files in the configured rules directory and refreshes the cache.
     */
    public AlertRuleCacheStatusResponse reload() {
        reloadInternal(true);
        return getStatus();
    }

    /**
     * Persists a newly created rule into the default CSV file and updates the in-memory cache.
     */
    public AlertRule create(AlertRule candidate) {
        synchronized (reloadLock) {
            RuleCacheSnapshot previous = cache.get();
            String uniqueAssetName = uniqueKey(candidate.channelName(), candidate.assetName(), candidate.name());
            for (AlertRule existing : previous.byId().values()) {
                if (uniqueKey(existing.channelName(), existing.assetName(), existing.name()).equals(uniqueAssetName)) {
                    throw AlertRuleException.conflict(
                            "Alert rule '" + candidate.name() + "' already exists for asset "
                                    + candidate.channelName() + "." + candidate.assetName());
                }
            }

            long assignedId = nextSequentialId(previous.byId());
            String targetFile = normalizeDefaultFile();
            Instant now = Instant.now();
            AlertRule saved = new AlertRule(
                    assignedId,
                    candidate.name(),
                    candidate.description(),
                    candidate.channelName(),
                    candidate.assetName(),
                    candidate.ruleType(),
                    candidate.severity(),
                    candidate.conditionGroup(),
                    candidate.mvelExpression(),
                    candidate.referencedSignals(),
                    candidate.messageTemplate(),
                    candidate.cooldownSeconds(),
                    candidate.autoResolve(),
                    candidate.enabled(),
                    now,
                    now,
                    targetFile);

            List<AlertRule> updatedRules = new ArrayList<>(previous.byId().values());
            updatedRules.add(saved);
            persistFileAndSwapCacheLocked(targetFile, updatedRules, previous, now);

            mvelRuleEngine.getOrCompile(saved.id(), saved.mvelExpression());
            eventPublisher.publishEvent(new AlertRuleChangedEvent(saved.id(), false));
            return saved;
        }
    }

    /**
     * Updates an existing rule in its owning CSV file and refreshes the in-memory cache.
     */
    public AlertRule update(Long id, AlertRule candidate) {
        return update(id, candidate, null);
    }

    /**
     * Same, but refuses the save when {@code expectedUpdatedAt} is given and the rule has changed since
     * (another user saved first), so concurrent editors cannot silently overwrite each other.
     */
    public AlertRule update(Long id, AlertRule candidate, Instant expectedUpdatedAt) {
        synchronized (reloadLock) {
            RuleCacheSnapshot previous = cache.get();
            AlertRule existing = previous.byId().get(id);
            if (existing == null) {
                throw AlertRuleException.notFound("Alert rule not found with id=" + id);
            }
            if (expectedUpdatedAt != null && !expectedUpdatedAt.equals(existing.updatedAt())) {
                throw AlertRuleException.conflict("Alert rule id=" + id + " was changed by someone else at "
                        + existing.updatedAt() + "; reload it and apply your change again");
            }

            String uniqueAssetName = uniqueKey(candidate.channelName(), candidate.assetName(), candidate.name());
            for (AlertRule other : previous.byId().values()) {
                if (!other.id().equals(id)
                        && uniqueKey(other.channelName(), other.assetName(), other.name()).equals(uniqueAssetName)) {
                    throw AlertRuleException.conflict(
                            "Alert rule '" + candidate.name() + "' already exists for asset "
                                    + candidate.channelName() + "." + candidate.assetName());
                }
            }

            Instant now = Instant.now();
            String owningFile = normalizeOwningFile(existing.sourceFile());
            AlertRule saved = new AlertRule(
                    existing.id(),
                    candidate.name(),
                    candidate.description(),
                    candidate.channelName(),
                    candidate.assetName(),
                    candidate.ruleType(),
                    candidate.severity(),
                    candidate.conditionGroup(),
                    candidate.mvelExpression(),
                    candidate.referencedSignals(),
                    candidate.messageTemplate(),
                    candidate.cooldownSeconds(),
                    candidate.autoResolve(),
                    candidate.enabled(),
                    existing.createdAt() != null ? existing.createdAt() : now,
                    now,
                    owningFile);

            List<AlertRule> updatedRules = new ArrayList<>(previous.byId().size());
            for (AlertRule r : previous.byId().values()) {
                updatedRules.add(r.id().equals(id) ? saved : r);
            }
            persistFileAndSwapCacheLocked(owningFile, updatedRules, previous, now);

            mvelRuleEngine.evictRule(id);
            mvelRuleEngine.getOrCompile(id, saved.mvelExpression());
            eventPublisher.publishEvent(new AlertRuleChangedEvent(id, true));
            return saved;
        }
    }

    /**
     * Enables or disables a rule in its owning CSV file and refreshes the in-memory cache.
     */
    public AlertRule setEnabled(Long id, boolean enabled) {
        synchronized (reloadLock) {
            RuleCacheSnapshot previous = cache.get();
            AlertRule existing = previous.byId().get(id);
            if (existing == null) {
                throw AlertRuleException.notFound("Alert rule not found with id=" + id);
            }

            Instant now = Instant.now();
            String owningFile = normalizeOwningFile(existing.sourceFile());
            AlertRule saved = new AlertRule(
                    existing.id(),
                    existing.name(),
                    existing.description(),
                    existing.channelName(),
                    existing.assetName(),
                    existing.ruleType(),
                    existing.severity(),
                    existing.conditionGroup(),
                    existing.mvelExpression(),
                    existing.referencedSignals(),
                    existing.messageTemplate(),
                    existing.cooldownSeconds(),
                    existing.autoResolve(),
                    enabled,
                    existing.createdAt() != null ? existing.createdAt() : now,
                    now,
                    owningFile);

            List<AlertRule> updatedRules = new ArrayList<>(previous.byId().size());
            for (AlertRule r : previous.byId().values()) {
                updatedRules.add(r.id().equals(id) ? saved : r);
            }
            persistFileAndSwapCacheLocked(owningFile, updatedRules, previous, now);

            if (!enabled) {
                eventPublisher.publishEvent(new AlertRuleChangedEvent(id, true));
            }
            return saved;
        }
    }

    /**
     * Deletes a rule from its owning CSV file and evicts it from the in-memory cache.
     */
    public void delete(Long id) {
        synchronized (reloadLock) {
            RuleCacheSnapshot previous = cache.get();
            AlertRule existing = previous.byId().get(id);
            if (existing == null) {
                throw AlertRuleException.notFound("Alert rule not found with id=" + id);
            }

            Instant now = Instant.now();
            String owningFile = normalizeOwningFile(existing.sourceFile());
            List<AlertRule> updatedRules = new ArrayList<>(previous.byId().size());
            for (AlertRule r : previous.byId().values()) {
                if (!r.id().equals(id)) {
                    updatedRules.add(r);
                }
            }
            persistFileAndSwapCacheLocked(owningFile, updatedRules, previous, now);

            mvelRuleEngine.evictRule(id);
            eventPublisher.publishEvent(new AlertRuleChangedEvent(id, true));
        }
    }

    public Optional<AlertRule> findById(Long id) {
        if (id == null) {
            return Optional.empty();
        }
        return Optional.ofNullable(cache.get().byId().get(id));
    }

    public List<AlertRule> findAll() {
        return List.copyOf(cache.get().byId().values());
    }

    public List<AlertRule> findEnabledByAsset(String channelName, String assetName) {
        if (channelName == null || assetName == null) {
            return List.of();
        }
        List<AlertRule> rules = cache.get().enabledByAsset().get(new AssetKey(channelName, assetName));
        return rules != null ? rules : List.of();
    }

    public AlertRuleCacheStatusResponse getStatus() {
        RuleCacheSnapshot snapshot = cache.get();
        AlertProperties.Rules rulesCfg = alertProperties.rules();
        int enabledCount = (int) snapshot.byId().values().stream().filter(AlertRule::enabled).count();
        return new AlertRuleCacheStatusResponse(
                resolveRootDirectory().toString(),
                rulesCfg.recursive(),
                rulesCfg.autoReloadEnabled(),
                rulesCfg.scanIntervalMs(),
                snapshot.lastScanAt(),
                snapshot.filesScanned(),
                snapshot.byId().size(),
                enabledCount,
                snapshot.loadedFiles(),
                snapshot.errors());
    }

    private void reloadInternal(boolean publishEvents) {
        synchronized (reloadLock) {
            Instant scanTime = Instant.now();
            AlertProperties.Rules rulesCfg = alertProperties.rules();
            Path root = resolveRootDirectory();
            List<String> errors = new ArrayList<>();
            List<String> loadedFiles = new ArrayList<>();
            List<AlertRule> parsedRules = new ArrayList<>();
            String fingerprint = "";

            if (!Files.exists(root)) {
                if (rulesCfg.createDirectoryIfMissing()) {
                    try {
                        Files.createDirectories(root);
                        log.info("Created alert rules directory: {}", root);
                    } catch (IOException e) {
                        String msg = "Failed to create alert rules directory '" + root + "': " + e.getMessage();
                        log.error(msg);
                        errors.add(msg);
                    }
                } else {
                    String msg = "Alert rules directory does not exist: " + root;
                    log.warn(msg);
                    errors.add(msg);
                }
            } else if (!Files.isDirectory(root)) {
                String msg = "Alert rules path is not a directory: " + root;
                log.error(msg);
                errors.add(msg);
            }

            if (Files.isDirectory(root)) {
                try {
                    List<Path> csvFiles = discoverCsvFiles(root, rulesCfg.recursive());
                    fingerprint = computeFingerprint(root, csvFiles);
                    Set<Long> seenIds = new HashSet<>();
                    Set<String> seenAssetNames = new HashSet<>();

                    for (Path file : csvFiles) {
                        String relativeName = relativePath(root, file);
                        loadedFiles.add(relativeName);
                        parseCsvFile(file, relativeName, parsedRules, seenIds, seenAssetNames, errors);
                    }
                } catch (IOException e) {
                    String msg = "Failed to scan alert rules directory '" + root + "': " + e.getMessage();
                    log.error(msg, e);
                    errors.add(msg);
                }
            }

            parsedRules.sort(Comparator.comparing(AlertRule::id));

            RuleCacheSnapshot previous = cache.get();
            RuleCacheSnapshot next = buildSnapshot(parsedRules, scanTime, loadedFiles, errors);

            cache.set(next);
            lastFingerprint = fingerprint;

            syncCompiledEngineAndPublishEvents(previous.byId(), next.byId(), publishEvents);

            log.atInfo()
                    .addKeyValue("event", "alert_rules_cache_loaded")
                    .addKeyValue("directory", root.toString())
                    .addKeyValue("filesScanned", next.filesScanned())
                    .addKeyValue("rulesLoaded", next.byId().size())
                    .addKeyValue("errors", next.errors().size())
                    .log("Loaded alert rules from CSV directory into memory cache");
        }
    }

    private void persistFileAndSwapCacheLocked(
            String owningFile,
            List<AlertRule> allRulesAfterMutation,
            RuleCacheSnapshot previous,
            Instant updatedAt) {
        Path root = resolveRootDirectory();
        List<AlertRule> fileRules = allRulesAfterMutation.stream()
                .filter(r -> owningFile.equals(normalizeOwningFile(r.sourceFile())))
                .sorted(Comparator.comparing(AlertRule::id))
                .toList();

        writeCsvFileAtomically(root, owningFile, fileRules);

        Set<String> loadedFileSet = new LinkedHashSet<>(previous.loadedFiles());
        loadedFileSet.add(owningFile);
        List<String> nextLoadedFiles = loadedFileSet.stream().sorted().toList();

        RuleCacheSnapshot next = buildSnapshot(allRulesAfterMutation, updatedAt, nextLoadedFiles, previous.errors());
        cache.set(next);
        refreshFingerprintLocked(root);
    }

    private static RuleCacheSnapshot buildSnapshot(
            List<AlertRule> rules,
            Instant scanTime,
            List<String> loadedFiles,
            List<String> errors) {
        List<AlertRule> sorted = new ArrayList<>(rules);
        sorted.sort(Comparator.comparing(AlertRule::id));

        Map<Long, AlertRule> byId = new LinkedHashMap<>(sorted.size());
        Map<AssetKey, List<AlertRule>> groupedEnabled = new LinkedHashMap<>();
        for (AlertRule rule : sorted) {
            byId.put(rule.id(), rule);
            if (rule.enabled()) {
                groupedEnabled.computeIfAbsent(
                        new AssetKey(rule.channelName(), rule.assetName()), k -> new ArrayList<>())
                        .add(rule);
            }
        }

        Map<AssetKey, List<AlertRule>> immutableEnabled = new LinkedHashMap<>(groupedEnabled.size());
        for (Map.Entry<AssetKey, List<AlertRule>> entry : groupedEnabled.entrySet()) {
            immutableEnabled.put(entry.getKey(), Collections.unmodifiableList(entry.getValue()));
        }

        return new RuleCacheSnapshot(
                Collections.unmodifiableMap(byId),
                Collections.unmodifiableMap(immutableEnabled),
                scanTime,
                loadedFiles.size(),
                Collections.unmodifiableList(new ArrayList<>(loadedFiles)),
                Collections.unmodifiableList(new ArrayList<>(errors)));
    }

    private void writeCsvFileAtomically(Path root, String relativeFile, List<AlertRule> fileRules) {
        try {
            Files.createDirectories(root);
            Path target = root.resolve(relativeFile).normalize();
            if (!target.startsWith(root)) {
                throw new IllegalArgumentException("Invalid alert rule CSV path outside rules directory: " + relativeFile);
            }
            Path parent = target.getParent();
            if (parent != null) {
                Files.createDirectories(parent);
            }

            Path tempFile = target.resolveSibling("." + target.getFileName() + ".tmp");
            try (BufferedWriter writer = Files.newBufferedWriter(tempFile, StandardCharsets.UTF_8)) {
                CsvCodec.writeCsvRow(CANONICAL_HEADERS, writer);
                for (AlertRule rule : fileRules) {
                    CsvCodec.writeCsvRow(toCsvRow(rule), writer);
                }
                writer.flush();
            }

            try {
                Files.move(tempFile, target, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
            } catch (AtomicMoveNotSupportedException e) {
                Files.move(tempFile, target, StandardCopyOption.REPLACE_EXISTING);
            }
        } catch (IOException e) {
            throw new IllegalStateException("Failed to write alert rule CSV file '" + relativeFile + "': " + e.getMessage(), e);
        }
    }

    private List<String> toCsvRow(AlertRule rule) {
        return List.of(
                String.valueOf(rule.id()),
                nonNull(rule.name()),
                nonNull(rule.description()),
                nonNull(rule.channelName()),
                nonNull(rule.assetName()),
                rule.ruleType() != null ? rule.ruleType().name() : RuleType.MVEL.name(),
                rule.severity() != null ? rule.severity().name() : AlertSeverity.WARNING.name(),
                serializeConditionGroup(rule.conditionGroup()),
                nonNull(rule.mvelExpression()),
                nonNull(rule.messageTemplate()),
                String.valueOf(rule.cooldownSeconds()),
                String.valueOf(rule.autoResolve()),
                String.valueOf(rule.enabled()),
                rule.createdAt() != null ? rule.createdAt().toString() : "",
                rule.updatedAt() != null ? rule.updatedAt().toString() : "");
    }

    private String serializeConditionGroup(ConditionGroup group) {
        if (group == null) {
            return "";
        }
        try {
            return objectMapper.writeValueAsString(group);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Failed to serialize conditionGroup to JSON", e);
        }
    }

    private void refreshFingerprintLocked(Path root) {
        try {
            if (Files.isDirectory(root)) {
                List<Path> csvFiles = discoverCsvFiles(root, alertProperties.rules().recursive());
                lastFingerprint = computeFingerprint(root, csvFiles);
            }
        } catch (IOException e) {
            log.warn("Failed to refresh CSV rules directory fingerprint after write: {}", e.getMessage());
        }
    }

    private String normalizeDefaultFile() {
        String configured = alertProperties.rules().defaultFile();
        String trimmed = configured != null ? configured.trim().replace('\\', '/') : "alert-rules.csv";
        if (trimmed.isEmpty()) {
            return "alert-rules.csv";
        }
        return trimmed.toLowerCase(Locale.ROOT).endsWith(".csv") ? trimmed : trimmed + ".csv";
    }

    private String normalizeOwningFile(String sourceFile) {
        String trimmed = trimToNull(sourceFile);
        return trimmed != null ? trimmed.replace('\\', '/') : normalizeDefaultFile();
    }

    private static long nextSequentialId(Map<Long, AlertRule> byId) {
        long max = 0L;
        for (Long existingId : byId.keySet()) {
            if (existingId != null && existingId > max && existingId <= MAX_SEQUENTIAL_ID_BASE) {
                max = existingId;
            }
        }
        long candidate = max + 1L;
        while (byId.containsKey(candidate)) {
            candidate++;
        }
        return candidate;
    }

    private static String nonNull(String value) {
        return value != null ? value : "";
    }

    private void syncCompiledEngineAndPublishEvents(
            Map<Long, AlertRule> oldRules,
            Map<Long, AlertRule> newRules,
            boolean publishEvents) {
        for (AlertRule rule : newRules.values()) {
            try {
                mvelRuleEngine.getOrCompile(rule.id(), rule.mvelExpression());
            } catch (Exception e) {
                log.warn("Failed to pre-compile MVEL rule id={}: {}", rule.id(), e.getMessage());
            }
        }

        if (!publishEvents) {
            return;
        }

        for (Long oldId : oldRules.keySet()) {
            if (!newRules.containsKey(oldId)) {
                mvelRuleEngine.evictRule(oldId);
                eventPublisher.publishEvent(new AlertRuleChangedEvent(oldId, true));
            }
        }

        for (Map.Entry<Long, AlertRule> entry : newRules.entrySet()) {
            Long id = entry.getKey();
            AlertRule nextRule = entry.getValue();
            AlertRule prevRule = oldRules.get(id);
            if (prevRule == null) {
                eventPublisher.publishEvent(new AlertRuleChangedEvent(id, false));
            } else if (hasRuleChanged(prevRule, nextRule)) {
                mvelRuleEngine.evictRule(id);
                mvelRuleEngine.getOrCompile(id, nextRule.mvelExpression());
                eventPublisher.publishEvent(new AlertRuleChangedEvent(id, true));
            }
        }
    }

    private static boolean hasRuleChanged(AlertRule a, AlertRule b) {
        return !Objects.equals(a.name(), b.name())
                || !Objects.equals(a.channelName(), b.channelName())
                || !Objects.equals(a.assetName(), b.assetName())
                || a.ruleType() != b.ruleType()
                || a.severity() != b.severity()
                || !Objects.equals(a.mvelExpression(), b.mvelExpression())
                || !Objects.equals(a.messageTemplate(), b.messageTemplate())
                || a.cooldownSeconds() != b.cooldownSeconds()
                || a.autoResolve() != b.autoResolve()
                || a.enabled() != b.enabled();
    }

    private void parseCsvFile(
            Path file,
            String sourceFile,
            List<AlertRule> sink,
            Set<Long> seenIds,
            Set<String> seenAssetNames,
            List<String> errors) {
        List<List<String>> records;
        Instant fileModifiedAt;
        try (BufferedReader reader = Files.newBufferedReader(file, StandardCharsets.UTF_8)) {
            records = CsvCodec.parseCsvRecords(reader);
            fileModifiedAt = Files.getLastModifiedTime(file).toInstant();
        } catch (IOException e) {
            String msg = sourceFile + ": failed to read CSV file: " + e.getMessage();
            log.error(msg);
            errors.add(msg);
            return;
        }

        if (records.isEmpty()) {
            return;
        }

        Map<String, Integer> headerIndex = buildHeaderIndex(records.getFirst());
        if (headerIndex.isEmpty()) {
            String msg = sourceFile + ": CSV header row is empty";
            log.warn(msg);
            errors.add(msg);
            return;
        }

        for (int i = 1; i < records.size(); i++) {
            List<String> row = records.get(i);
            if (CsvCodec.isBlankRow(row)) {
                continue;
            }
            int rowNumber = i + 1; // 1-based line/record number including header
            try {
                AlertRule rule = parseRuleRow(row, headerIndex, sourceFile, fileModifiedAt);
                if (!seenIds.add(rule.id())) {
                    throw AlertRuleException.conflict("Duplicate rule id=" + rule.id());
                }
                String uniqueAssetKey = uniqueKey(rule.channelName(), rule.assetName(), rule.name());
                if (!seenAssetNames.add(uniqueAssetKey)) {
                    throw AlertRuleException.conflict(
                            "Duplicate rule '" + rule.name() + "' for asset " + rule.channelName() + "." + rule.assetName());
                }
                sink.add(rule);
            } catch (Exception e) {
                String msg = sourceFile + " row " + rowNumber + ": " + e.getMessage();
                log.warn("Skipping invalid alert rule in {}: {}", sourceFile, msg);
                errors.add(msg);
            }
        }
    }

    private AlertRule parseRuleRow(
            List<String> row,
            Map<String, Integer> headerIndex,
            String sourceFile,
            Instant fileModifiedAt) throws IOException {
        String name = requireNonBlank(cell(row, headerIndex, "name"), "name");
        String channelName = requireNonBlank(cell(row, headerIndex, "channelname", "channel"), "channel_name");
        String assetName = requireNonBlank(cell(row, headerIndex, "assetname", "asset", "device"), "asset_name");
        String description = trimToNull(cell(row, headerIndex, "description"));
        String messageTemplate = trimToNull(cell(row, headerIndex, "messagetemplate"));

        String conditionGroupJson = trimToNull(cell(row, headerIndex, "conditiongroupjson", "conditiongroup"));
        String rawMvel = trimToNull(cell(row, headerIndex, "mvelexpression", "expression"));

        RuleType ruleType = parseRuleType(cell(row, headerIndex, "ruletype"), conditionGroupJson != null);
        AlertSeverity severity = parseSeverity(cell(row, headerIndex, "severity"));
        int cooldownSeconds = parseNonNegativeInt(cell(row, headerIndex, "cooldownseconds"), 0, "cooldown_seconds");
        boolean autoResolve = parseBoolean(cell(row, headerIndex, "autoresolve"), true, "auto_resolve");
        boolean enabled = parseBoolean(cell(row, headerIndex, "enabled"), true, "enabled");
        Instant createdAt = parseInstantOrDefault(cell(row, headerIndex, "createdat"), fileModifiedAt, "created_at");
        Instant updatedAt = parseInstantOrDefault(cell(row, headerIndex, "updatedat"), fileModifiedAt, "updated_at");

        Long id = parseIdOrDeterministic(cell(row, headerIndex, "id"), channelName, assetName, name);

        ConditionGroup parsedGroup = null;
        String compiledExpression;
        Set<String> referencedSignals;

        if (ruleType == RuleType.STRUCTURED) {
            if (conditionGroupJson == null) {
                throw AlertRuleException.invalidCondition("condition_group_json is required for STRUCTURED rules");
            }
            parsedGroup = objectMapper.readValue(conditionGroupJson, ConditionGroup.class);
            RuleExpressionBuilder.TranspiledExpression transpiled = expressionBuilder.build(parsedGroup);
            MvelRuleEngine.CompiledRule compiled = mvelRuleEngine.compile(transpiled.mvelExpression());
            compiledExpression = compiled.expression();
            referencedSignals = transpiled.referencedSignals();
        } else {
            if (rawMvel == null) {
                throw AlertRuleException.invalidExpression("mvel_expression is required for MVEL rules");
            }
            MvelRuleEngine.CompiledRule compiled = mvelRuleEngine.compile(rawMvel);
            compiledExpression = compiled.expression();
            referencedSignals = compiled.referencedSignals();
        }

        return new AlertRule(
                id,
                name,
                description,
                channelName,
                assetName,
                ruleType,
                severity,
                parsedGroup,
                compiledExpression,
                referencedSignals,
                messageTemplate,
                cooldownSeconds,
                autoResolve,
                enabled,
                createdAt,
                updatedAt,
                sourceFile);
    }

    private Path resolveRootDirectory() {
        return Path.of(alertProperties.rules().directory()).toAbsolutePath().normalize();
    }

    private static List<Path> discoverCsvFiles(Path root, boolean recursive) throws IOException {
        int maxDepth = recursive ? Integer.MAX_VALUE : 1;
        try (Stream<Path> walk = Files.walk(root, maxDepth)) {
            return walk
                    .filter(Files::isRegularFile)
                    .filter(CsvAlertRuleStore::isActiveCsvFile)
                    .sorted(Comparator.comparing(p -> relativePath(root, p)))
                    .toList();
        }
    }

    private static boolean isActiveCsvFile(Path path) {
        String filename = path.getFileName() != null ? path.getFileName().toString() : "";
        String lower = filename.toLowerCase(Locale.ROOT);
        if (!lower.endsWith(".csv")) {
            return false;
        }
        return !filename.startsWith(".") && !filename.startsWith("~") && !lower.endsWith(".tmp");
    }

    private static String computeFingerprint(Path root, List<Path> files) throws IOException {
        StringBuilder sb = new StringBuilder();
        for (Path file : files) {
            sb.append(relativePath(root, file))
                    .append('|')
                    .append(Files.size(file))
                    .append('|')
                    .append(Files.getLastModifiedTime(file).toMillis())
                    .append(';');
        }
        return sb.toString();
    }

    private static String relativePath(Path root, Path file) {
        return root.relativize(file).toString().replace('\\', '/');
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

    private static String requireNonBlank(String raw, String field) {
        String trimmed = trimToNull(raw);
        if (trimmed == null) {
            throw AlertRuleException.invalidCondition("Missing required CSV field '" + field + "'");
        }
        return trimmed;
    }

    private static String trimToNull(String raw) {
        if (raw == null) {
            return null;
        }
        String trimmed = raw.trim();
        return trimmed.isEmpty() ? null : trimmed;
    }

    private static RuleType parseRuleType(String raw, boolean hasConditionGroup) {
        String trimmed = trimToNull(raw);
        if (trimmed == null) {
            return hasConditionGroup ? RuleType.STRUCTURED : RuleType.MVEL;
        }
        try {
            return RuleType.valueOf(trimmed.toUpperCase(Locale.ROOT));
        } catch (IllegalArgumentException e) {
            throw AlertRuleException.invalidCondition("Invalid rule_type '" + trimmed + "' (expected STRUCTURED or MVEL)");
        }
    }

    private static AlertSeverity parseSeverity(String raw) {
        String trimmed = trimToNull(raw);
        if (trimmed == null) {
            return AlertSeverity.WARNING;
        }
        try {
            return AlertSeverity.valueOf(trimmed.toUpperCase(Locale.ROOT));
        } catch (IllegalArgumentException e) {
            throw AlertRuleException.invalidCondition(
                    "Invalid severity '" + trimmed + "' (expected INFO, WARNING, or CRITICAL)");
        }
    }

    private static int parseNonNegativeInt(String raw, int defaultValue, String field) {
        String trimmed = trimToNull(raw);
        if (trimmed == null) {
            return defaultValue;
        }
        try {
            int parsed = Integer.parseInt(trimmed);
            if (parsed < 0) {
                throw AlertRuleException.invalidCondition(field + " must be >= 0");
            }
            return parsed;
        } catch (NumberFormatException e) {
            throw AlertRuleException.invalidCondition("Invalid integer for '" + field + "': " + trimmed);
        }
    }

    private static boolean parseBoolean(String raw, boolean defaultValue, String field) {
        String trimmed = trimToNull(raw);
        if (trimmed == null) {
            return defaultValue;
        }
        if ("true".equalsIgnoreCase(trimmed)) {
            return true;
        }
        if ("false".equalsIgnoreCase(trimmed)) {
            return false;
        }
        throw AlertRuleException.invalidCondition("Invalid boolean for '" + field + "': " + trimmed);
    }

    private static Instant parseInstantOrDefault(String raw, Instant fallback, String field) {
        String trimmed = trimToNull(raw);
        if (trimmed == null) {
            return fallback;
        }
        try {
            return Instant.parse(trimmed);
        } catch (Exception e) {
            throw AlertRuleException.invalidCondition("Invalid ISO-8601 timestamp for '" + field + "': " + trimmed);
        }
    }

    private static Long parseIdOrDeterministic(String raw, String channelName, String assetName, String name) {
        String trimmed = trimToNull(raw);
        if (trimmed != null) {
            try {
                long id = Long.parseLong(trimmed);
                if (id <= 0) {
                    throw AlertRuleException.invalidCondition("id must be a positive integer");
                }
                return id;
            } catch (NumberFormatException e) {
                throw AlertRuleException.invalidCondition("Invalid rule id '" + trimmed + "'");
            }
        }
        return deterministicId(channelName, assetName, name);
    }

    static long deterministicId(String channelName, String assetName, String name) {
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            byte[] digest = md.digest(uniqueKey(channelName, assetName, name).getBytes(StandardCharsets.UTF_8));
            long value = 0L;
            for (int i = 0; i < 8; i++) {
                value = (value << 8) | (digest[i] & 0xFFL);
            }
            long positive = value & Long.MAX_VALUE;
            return positive == 0L ? 1L : positive;
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 unavailable", e);
        }
    }

    private static String uniqueKey(String channelName, String assetName, String name) {
        return (channelName + "|" + assetName + "|" + name).toLowerCase(Locale.ROOT);
    }
}
