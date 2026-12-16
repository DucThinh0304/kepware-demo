package com.fpt.kepware.service.onboarding;

import java.io.IOException;
import java.io.Reader;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Optional;
import java.util.Set;

import com.fpt.kepware.config.OnboardingProperties;
import com.fpt.kepware.dto.AssetDeviceRequest;
import com.fpt.kepware.dto.CreateChannelRequest;
import com.fpt.kepware.dto.GroupSignalRequest;
import com.fpt.kepware.dto.IotItemRequest;
import com.fpt.kepware.dto.MqttClientRequest;
import com.fpt.kepware.dto.PublishFormat;
import com.fpt.kepware.dto.PublishMode;
import com.fpt.kepware.dto.SignalRequest;
import com.fpt.kepware.dto.onboarding.DeviceDeletionResult;
import com.fpt.kepware.dto.onboarding.DeviceOnboardingRequest;
import com.fpt.kepware.dto.onboarding.DeviceProvisioningResult;
import com.fpt.kepware.dto.onboarding.DeviceTemplate;
import com.fpt.kepware.dto.onboarding.DeviceProvisioningResult.Action;
import com.fpt.kepware.dto.onboarding.OnboardedDeviceResponse;
import com.fpt.kepware.dto.onboarding.OnboardedDeviceResponse.MonitorSummary;
import com.fpt.kepware.dto.onboarding.OnboardedDeviceStatus;
import com.fpt.kepware.dto.onboarding.OnboardingImportResponse;
import com.fpt.kepware.entity.OnboardedDeviceEntity;
import com.fpt.kepware.entity.OnboardedMonitorEntity;
import com.fpt.kepware.repository.OnboardedDeviceRepository;
import com.fpt.kepware.service.ChannelService;
import com.fpt.kepware.service.DeviceService;
import com.fpt.kepware.service.DeviceSnapshotCache;
import com.fpt.kepware.service.InfluxDbTelemetryService;
import com.fpt.kepware.service.IotGatewayService;
import com.fpt.kepware.service.KepwarePayloadParser.DeviceKey;
import com.fpt.kepware.service.SignalService;
import com.fpt.kepware.service.onboarding.DeviceTemplateCatalog.ResolvedDeviceSpec;
import com.fpt.kepware.service.onboarding.DeviceTemplateCatalog.ResolvedMetric;
import com.fpt.kepware.service.onboarding.OnboardingCsvParser.ParseError;
import com.fpt.kepware.service.onboarding.OnboardingCsvParser.ParseOutcome;
import com.fpt.kepware.service.onboarding.OnboardingCsvParser.ParsedDeviceRow;

import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.stereotype.Service;
import org.springframework.web.client.RestClientResponseException;

/**
 * Orchestrates zero-config CSV device onboarding:
 * <ul>
 *   <li>Parses business CSV rows ({@code device_type}, {@code serial_number}, {@code device_name}, {@code monitors})</li>
 *   <li>Resolves Kepware driver/tag templates (with optional Simulator fallback)</li>
 *   <li>Enforces strict 1:1 channel-to-device mapping ({@code kepware_channel = serial_number})</li>
 *   <li>Idempotently provisions Channel -> Device -> Tag Group -> Tags -> IoT Gateway MQTT Agent -> IoT Items</li>
 *   <li>Persists the mapping in PostgreSQL and refreshes {@link DeviceRegistryCache}</li>
 * </ul>
 */
@Service
public class DeviceOnboardingService {

    private static final Logger log = LoggerFactory.getLogger(DeviceOnboardingService.class);
    private static final String MQTT_CLIENTS_COLLECTION = "mqtt_clients";

    private final OnboardingProperties props;
    private final OnboardingCsvParser csvParser;
    private final DeviceTemplateCatalog templateCatalog;
    private final ChannelService channelService;
    private final DeviceService deviceService;
    private final SignalService signalService;
    private final IotGatewayService iotGatewayService;
    private final OnboardedDeviceRepository repository;
    private final DeviceRegistryCache registryCache;
    private final InfluxDbTelemetryService influxDbTelemetryService;
    private final @Nullable DeviceSnapshotCache snapshotCache;
    private final @Nullable DeviceSnapshotCache ingestorSnapshotCache;

    public DeviceOnboardingService(
            OnboardingProperties props,
            OnboardingCsvParser csvParser,
            DeviceTemplateCatalog templateCatalog,
            ChannelService channelService,
            DeviceService deviceService,
            SignalService signalService,
            IotGatewayService iotGatewayService,
            OnboardedDeviceRepository repository,
            DeviceRegistryCache registryCache,
            InfluxDbTelemetryService influxDbTelemetryService) {
        this(props, csvParser, templateCatalog, channelService, deviceService, signalService,
                iotGatewayService, repository, registryCache, influxDbTelemetryService, null, null);
    }

    public DeviceOnboardingService(
            OnboardingProperties props,
            OnboardingCsvParser csvParser,
            DeviceTemplateCatalog templateCatalog,
            ChannelService channelService,
            DeviceService deviceService,
            SignalService signalService,
            IotGatewayService iotGatewayService,
            OnboardedDeviceRepository repository,
            DeviceRegistryCache registryCache,
            InfluxDbTelemetryService influxDbTelemetryService,
            @Nullable DeviceSnapshotCache snapshotCache) {
        this(props, csvParser, templateCatalog, channelService, deviceService, signalService,
                iotGatewayService, repository, registryCache, influxDbTelemetryService, snapshotCache, null);
    }

    @Autowired
    public DeviceOnboardingService(
            OnboardingProperties props,
            OnboardingCsvParser csvParser,
            DeviceTemplateCatalog templateCatalog,
            ChannelService channelService,
            DeviceService deviceService,
            SignalService signalService,
            IotGatewayService iotGatewayService,
            OnboardedDeviceRepository repository,
            DeviceRegistryCache registryCache,
            InfluxDbTelemetryService influxDbTelemetryService,
            @Nullable DeviceSnapshotCache snapshotCache,
            @Qualifier("ingestorSnapshotCache") @Nullable DeviceSnapshotCache ingestorSnapshotCache) {
        this.props = props;
        this.csvParser = csvParser;
        this.templateCatalog = templateCatalog;
        this.channelService = channelService;
        this.deviceService = deviceService;
        this.signalService = signalService;
        this.iotGatewayService = iotGatewayService;
        this.repository = repository;
        this.registryCache = registryCache;
        this.influxDbTelemetryService = influxDbTelemetryService;
        this.snapshotCache = snapshotCache;
        this.ingestorSnapshotCache = ingestorSnapshotCache;
    }

    /**
     * Parses and processes a client CSV. When {@code dryRun=true}, resolves templates and diffs
     * against PostgreSQL without sending any writes to Kepware or the database.
     */
    public OnboardingImportResponse importCsv(Reader csvReader, boolean dryRun) throws IOException {
        ParseOutcome parsed = csvParser.parse(csvReader);
        return executeBatch(parsed, dryRun, "CSV");
    }

    /**
     * Processes a batch of JSON device onboarding requests through the same 1:1 channel-to-device
     * template resolution and idempotent Kepware provisioning pipeline as CSV imports.
     */
    public OnboardingImportResponse importDevices(List<DeviceOnboardingRequest> requests, boolean dryRun) {
        ParseOutcome parsed = csvParser.normalizeRequests(requests);
        return executeBatch(parsed, dryRun, "JSON");
    }

    /**
     * Onboards or updates a single device from a JSON REST payload.
     */
    public DeviceProvisioningResult onboardDevice(DeviceOnboardingRequest request, boolean dryRun) {
        if (request == null) {
            throw new IllegalArgumentException("Device onboarding payload must not be null");
        }
        OnboardingImportResponse batch = importDevices(List.of(request), dryRun);
        return batch.results().getFirst();
    }

    private OnboardingImportResponse executeBatch(ParseOutcome parsed, boolean dryRun, String source) {
        List<DeviceProvisioningResult> results = new ArrayList<>();

        for (ParseError err : parsed.errors()) {
            results.add(DeviceProvisioningResult.failed(
                    err.serialNumber(),
                    err.deviceType(),
                    err.deviceName(),
                    null,
                    null,
                    err.message(),
                    List.of()));
        }

        Set<String> claimedChannelsInBatch = new LinkedHashSet<>();

        for (ParsedDeviceRow row : parsed.devices()) {
            DeviceProvisioningResult result = processSingleDevice(row, dryRun, claimedChannelsInBatch);
            results.add(result);
        }

        int created = 0;
        int updated = 0;
        int unchanged = 0;
        int failed = 0;
        for (DeviceProvisioningResult r : results) {
            switch (r.action()) {
                case CREATED, PLANNED_CREATE -> created++;
                case UPDATED, PLANNED_UPDATE -> updated++;
                case UNCHANGED -> unchanged++;
                case FAILED -> failed++;
            }
        }

        log.atInfo()
                .addKeyValue("event", dryRun ? "device_onboarding_preview" : "device_onboarding_import")
                .addKeyValue("source", source)
                .addKeyValue("totalCsvRows", parsed.totalCsvRows())
                .addKeyValue("devicesProcessed", results.size())
                .addKeyValue("created", created)
                .addKeyValue("updated", updated)
                .addKeyValue("unchanged", unchanged)
                .addKeyValue("failed", failed)
                .log("Completed {} device onboarding {}", source, dryRun ? "dry-run preview" : "import");

        return new OnboardingImportResponse(
                dryRun,
                Instant.now(),
                parsed.totalCsvRows(),
                results.size(),
                created,
                updated,
                unchanged,
                failed,
                List.copyOf(results));
    }

    public List<OnboardedDeviceResponse> listDevices(String deviceType, String search) {
        String typeFilter = trimToNull(deviceType);
        String query = search != null && !search.isBlank() ? search.trim().toLowerCase(Locale.ROOT) : null;

        return repository.findAllByOrderByUpdatedAtDesc().stream()
                .filter(d -> typeFilter == null || typeFilter.equalsIgnoreCase(d.getDeviceType()))
                .filter(d -> query == null || matchesSearch(d, query))
                .map(DeviceOnboardingService::toResponse)
                .toList();
    }

    public OnboardedDeviceResponse getDeviceBySerial(String serialNumber) {
        return toResponse(findDeviceEntityOrThrow(serialNumber));
    }

    /**
     * Removes an onboarded device from PostgreSQL and in-memory caches, and optionally deletes
     * its Kepware IoT Gateway items and dedicated 1:1 channel (shared MQTT agents are left intact).
     */
    public DeviceDeletionResult deleteDevice(String serialNumber, boolean deleteFromKepware) {
        OnboardedDeviceEntity entity = findDeviceEntityOrThrow(serialNumber);
        List<String> deletedIotItems = new ArrayList<>();
        List<String> warnings = new ArrayList<>();
        boolean kepwareChannelDeleted = false;

        if (deleteFromKepware) {
            String mqttAgent = entity.getKepwareMqttAgent();
            if (mqttAgent != null && !mqttAgent.isBlank()) {
                for (OnboardedMonitorEntity monitor : entity.getMonitors()) {
                    String itemName = resolveIotItemName(entity, monitor);
                    if (deleteIfPresent(() -> iotGatewayService.deleteIotItem(
                            MQTT_CLIENTS_COLLECTION, mqttAgent, itemName))) {
                        deletedIotItems.add(itemName);
                    } else {
                        warnings.add("IoT item '" + itemName + "' was already absent in Kepware");
                    }
                }
            }

            if (deleteIfPresent(() -> channelService.deleteChannel(entity.getKepwareChannel()))) {
                kepwareChannelDeleted = true;
            } else {
                warnings.add("Kepware channel '" + entity.getKepwareChannel() + "' was already absent in Kepware");
            }
        }

        repository.delete(entity);

        DeviceKey key = new DeviceKey(entity.getKepwareChannel(), entity.getKepwareDevice());
        registryCache.unregister(key);
        if (snapshotCache != null) {
            snapshotCache.remove(key);
        }
        if (ingestorSnapshotCache != null) {
            ingestorSnapshotCache.remove(key);
        }

        log.atInfo()
                .addKeyValue("event", "device_onboarding_delete")
                .addKeyValue("serialNumber", entity.getSerialNumber())
                .addKeyValue("kepwareChannel", entity.getKepwareChannel())
                .addKeyValue("deleteFromKepware", deleteFromKepware)
                .addKeyValue("kepwareChannelDeleted", kepwareChannelDeleted)
                .addKeyValue("deletedIotItems", deletedIotItems.size())
                .log("Deleted onboarded device '{}'", entity.getSerialNumber());

        return new DeviceDeletionResult(
                entity.getSerialNumber(),
                entity.getDeviceType(),
                entity.getDeviceName(),
                entity.getKepwareChannel(),
                entity.getKepwareDevice(),
                entity.getKepwareMqttAgent(),
                deleteFromKepware,
                kepwareChannelDeleted,
                List.copyOf(deletedIotItems),
                List.copyOf(warnings));
    }

    public List<Map<String, Object>> queryTelemetryBySerial(
            String serialNumber,
            PublishMode mode,
            String range,
            Instant start,
            Instant stop,
            int limit) {
        OnboardedDeviceEntity entity = findDeviceEntityOrThrow(serialNumber);
        return influxDbTelemetryService.queryRecent(
                entity.getKepwareChannel(),
                entity.getKepwareDevice(),
                mode,
                range,
                start,
                stop,
                limit);
    }

    public List<Map<String, Object>> queryTelemetryForExportBySerial(
            String serialNumber,
            PublishMode mode,
            String range,
            Instant start,
            Instant stop,
            int limit) {
        OnboardedDeviceEntity entity = findDeviceEntityOrThrow(serialNumber);
        return influxDbTelemetryService.queryForExport(
                entity.getKepwareChannel(),
                entity.getKepwareDevice(),
                mode,
                range,
                start,
                stop,
                limit);
    }

    private DeviceProvisioningResult processSingleDevice(
            ParsedDeviceRow row,
            boolean dryRun,
            Set<String> claimedChannelsInBatch) {
        Optional<OnboardedDeviceEntity> existingOpt = repository.findBySerialNumberIgnoreCase(row.serialNumber());
        String existingChannel = existingOpt.map(OnboardedDeviceEntity::getKepwareChannel).orElse(null);
        String existingDevice = existingOpt.map(OnboardedDeviceEntity::getKepwareDevice).orElse(null);

        ResolvedDeviceSpec spec;
        try {
            spec = templateCatalog.resolve(row, existingChannel, existingDevice);
        } catch (IllegalArgumentException e) {
            return DeviceProvisioningResult.failed(
                    row.serialNumber(), row.deviceType(), row.deviceName(),
                    existingChannel, existingDevice, e.getMessage(), List.of());
        }

        String channelKey = spec.kepwareChannel().toLowerCase(Locale.ROOT);
        if (!claimedChannelsInBatch.add(channelKey)) {
            return DeviceProvisioningResult.failed(
                    row.serialNumber(), row.deviceType(), row.deviceName(),
                    spec.kepwareChannel(), spec.kepwareDevice(),
                    "Kepware channel name '" + spec.kepwareChannel()
                            + "' collides with another device in the same CSV batch",
                    spec.warnings());
        }

        // Enforce 1 channel <-> 1 device against existing PostgreSQL records
        Optional<OnboardedDeviceEntity> channelOwner = repository.findByKepwareChannel(spec.kepwareChannel());
        if (channelOwner.isPresent()
                && !channelOwner.get().getSerialNumber().equalsIgnoreCase(row.serialNumber())) {
            return DeviceProvisioningResult.failed(
                    row.serialNumber(), row.deviceType(), row.deviceName(),
                    spec.kepwareChannel(), spec.kepwareDevice(),
                    "Kepware channel '" + spec.kepwareChannel() + "' is already assigned to serial_number '"
                            + channelOwner.get().getSerialNumber() + "' (1 channel maps to 1 device)",
                    spec.warnings());
        }

        String mqttAgent = resolveMqttAgentName(spec.publishMode());

        // Compute existing vs new monitors for idempotent upsert
        Map<String, OnboardedMonitorEntity> existingMonitorsByLower = new LinkedHashMap<>();
        if (existingOpt.isPresent()) {
            for (OnboardedMonitorEntity m : existingOpt.get().getMonitors()) {
                existingMonitorsByLower.put(m.getMetricName().toLowerCase(Locale.ROOT), m);
            }
        }

        List<ResolvedMetric> monitorsToAdd = new ArrayList<>();
        List<String> existingMonitorNames = new ArrayList<>();
        for (ResolvedMetric m : spec.metrics()) {
            if (existingMonitorsByLower.containsKey(m.metricName().toLowerCase(Locale.ROOT))) {
                existingMonitorNames.add(m.metricName());
            } else {
                monitorsToAdd.add(m);
            }
        }

        boolean metadataChanged = existingOpt.isPresent() && (
                !existingOpt.get().getDeviceName().equals(spec.deviceName())
                        || existingOpt.get().getPublishMode() != spec.publishMode()
                        || existingOpt.get().getStatus() != OnboardedDeviceStatus.PROVISIONED
        );

        if (dryRun) {
            Action plannedAction;
            if (existingOpt.isEmpty()) {
                plannedAction = Action.PLANNED_CREATE;
            } else if (!monitorsToAdd.isEmpty() || metadataChanged) {
                plannedAction = Action.PLANNED_UPDATE;
            } else {
                plannedAction = Action.UNCHANGED;
            }
            return new DeviceProvisioningResult(
                    spec.serialNumber(),
                    spec.deviceType(),
                    spec.deviceName(),
                    plannedAction,
                    spec.publishMode(),
                    spec.kepwareChannel(),
                    spec.kepwareDevice(),
                    spec.kepwareTagGroup(),
                    spec.driver(),
                    mqttAgent,
                    monitorsToAdd.stream().map(ResolvedMetric::metricName).toList(),
                    List.copyOf(existingMonitorNames),
                    spec.warnings(),
                    null);
        }

        // Live idempotent provisioning against Kepware Config API
        return provisionLive(spec, mqttAgent, existingOpt.orElse(null), existingMonitorsByLower, metadataChanged);
    }

    private DeviceProvisioningResult provisionLive(
            ResolvedDeviceSpec spec,
            String mqttAgent,
            OnboardedDeviceEntity existingEntity,
            Map<String, OnboardedMonitorEntity> existingMonitorsByLower,
            boolean metadataChanged) {
        Instant now = Instant.now();
        boolean isNewDevice = (existingEntity == null);
        List<String> createdMonitors = new ArrayList<>();
        List<String> alreadyExistingMonitors = new ArrayList<>();
        List<String> monitorErrors = new ArrayList<>();
        List<OnboardedMonitorEntity> newlyPersistedMonitors = new ArrayList<>();

        try {
            // 1. Dedicated 1:1 Channel named after serial_number
            boolean channelCreated = ensureChannel(spec);
            // 2. Single Device inside that channel
            boolean deviceCreated = ensureDevice(spec);
            // 3. Tag Group inside that device
            boolean groupCreated = ensureTagGroup(spec);
            // 4. IoT Gateway MQTT Client agent for the device's publish mode
            ensureMqttAgent(spec.publishMode(), mqttAgent);

            // 5. Provision each monitored metric (Kepware Tag + IoT Gateway Item)
            for (ResolvedMetric metric : spec.metrics()) {
                boolean knownInDb = existingMonitorsByLower.containsKey(metric.metricName().toLowerCase(Locale.ROOT));
                try {
                    boolean tagCreated = ensureSignal(spec, metric);
                    String serverTag = spec.kepwareChannel() + "." + spec.kepwareDevice()
                            + "." + spec.kepwareTagGroup() + "." + metric.kepwareTagName();
                    boolean itemCreated = ensureIotItem(mqttAgent, serverTag, itemPublishMode(spec), metric);

                    if (!knownInDb) {
                        OnboardedMonitorEntity monitorEntity = new OnboardedMonitorEntity();
                        monitorEntity.setMetricName(metric.metricName());
                        monitorEntity.setKepwareTagName(metric.kepwareTagName());
                        monitorEntity.setKepwareAddress(metric.kepwareAddress());
                        monitorEntity.setKepwareIotItemName(IotGatewayService.iotItemName(serverTag));
                        monitorEntity.setDataType(metric.dataType());
                        monitorEntity.setScanRateMs(metric.scanRateMs());
                        monitorEntity.setUnit(metric.unit());
                        monitorEntity.setEnabled(true);
                        monitorEntity.setCreatedAt(now);
                        newlyPersistedMonitors.add(monitorEntity);
                        createdMonitors.add(metric.metricName());
                    } else if (tagCreated || itemCreated) {
                        createdMonitors.add(metric.metricName());
                    } else {
                        alreadyExistingMonitors.add(metric.metricName());
                    }
                } catch (Exception e) {
                    monitorErrors.add(metric.metricName() + ": " + e.getMessage());
                    log.warn("Failed provisioning monitor '{}' for device {} ({}): {}",
                            metric.metricName(), spec.serialNumber(), spec.kepwareChannel(), e.getMessage());
                }
            }

            OnboardedDeviceEntity entity = isNewDevice ? new OnboardedDeviceEntity() : existingEntity;
            if (isNewDevice) {
                entity.setSerialNumber(spec.serialNumber());
                entity.setKepwareChannel(spec.kepwareChannel());
                entity.setKepwareDevice(spec.kepwareDevice());
                entity.setCreatedAt(now);
            }
            entity.setDeviceType(spec.deviceType());
            entity.setDeviceName(spec.deviceName());
            entity.setDeviceAddress(spec.deviceId());
            entity.setPublishMode(spec.publishMode());
            entity.setKepwareTagGroup(spec.kepwareTagGroup());
            entity.setKepwareDriver(spec.driver());
            entity.setKepwareMqttAgent(mqttAgent);
            entity.setUpdatedAt(now);

            for (OnboardedMonitorEntity added : newlyPersistedMonitors) {
                entity.addMonitor(added);
            }

            if (monitorErrors.isEmpty()) {
                entity.setStatus(OnboardedDeviceStatus.PROVISIONED);
                entity.setLastError(null);
            } else if (!createdMonitors.isEmpty() || !alreadyExistingMonitors.isEmpty()) {
                entity.setStatus(OnboardedDeviceStatus.PARTIAL);
                entity.setLastError(String.join("; ", monitorErrors));
            } else {
                entity.setStatus(OnboardedDeviceStatus.FAILED);
                entity.setLastError(String.join("; ", monitorErrors));
            }

            OnboardedDeviceEntity saved = repository.save(entity);
            registryCache.register(saved);

            List<String> resultWarnings = new ArrayList<>(spec.warnings());

            if (!monitorErrors.isEmpty()) {
                return new DeviceProvisioningResult(
                        spec.serialNumber(),
                        spec.deviceType(),
                        spec.deviceName(),
                        Action.FAILED,
                        spec.publishMode(),
                        spec.kepwareChannel(),
                        spec.kepwareDevice(),
                        spec.kepwareTagGroup(),
                        spec.driver(),
                        mqttAgent,
                        List.copyOf(createdMonitors),
                        List.copyOf(alreadyExistingMonitors),
                        List.copyOf(resultWarnings),
                        String.join("; ", monitorErrors));
            }

            Action action;
            if (isNewDevice) {
                action = Action.CREATED;
            } else if (channelCreated || deviceCreated || groupCreated || !createdMonitors.isEmpty() || metadataChanged) {
                action = Action.UPDATED;
            } else {
                action = Action.UNCHANGED;
            }

            if (action == Action.CREATED || action == Action.UPDATED) {
                log.info("ASSET_ONBOARDED device={} group={} sf_was_empty=true",
                        spec.serialNumber(), spec.publishMode().name());
            }

            return new DeviceProvisioningResult(
                    spec.serialNumber(),
                    spec.deviceType(),
                    spec.deviceName(),
                    action,
                    spec.publishMode(),
                    spec.kepwareChannel(),
                    spec.kepwareDevice(),
                    spec.kepwareTagGroup(),
                    spec.driver(),
                    mqttAgent,
                    List.copyOf(createdMonitors),
                    List.copyOf(alreadyExistingMonitors),
                    List.copyOf(resultWarnings),
                    null);
        } catch (Exception e) {
            log.error("Failed to provision device serial={} (channel={}): {}",
                    spec.serialNumber(), spec.kepwareChannel(), e.getMessage());
            persistFailureRecord(spec, mqttAgent, existingEntity, now, e.getMessage());
            return DeviceProvisioningResult.failed(
                    spec.serialNumber(),
                    spec.deviceType(),
                    spec.deviceName(),
                    spec.kepwareChannel(),
                    spec.kepwareDevice(),
                    e.getMessage(),
                    spec.warnings());
        }
    }

    private void persistFailureRecord(
            ResolvedDeviceSpec spec,
            String mqttAgent,
            OnboardedDeviceEntity existingEntity,
            Instant now,
            String errorMessage) {
        try {
            OnboardedDeviceEntity entity = existingEntity != null ? existingEntity : new OnboardedDeviceEntity();
            if (existingEntity == null) {
                entity.setSerialNumber(spec.serialNumber());
                entity.setKepwareChannel(spec.kepwareChannel());
                entity.setKepwareDevice(spec.kepwareDevice());
                entity.setCreatedAt(now);
            }
            entity.setDeviceType(spec.deviceType());
            entity.setDeviceName(spec.deviceName());
            entity.setDeviceAddress(spec.deviceId());
            entity.setPublishMode(spec.publishMode());
            entity.setKepwareTagGroup(spec.kepwareTagGroup());
            entity.setKepwareDriver(spec.driver());
            entity.setKepwareMqttAgent(mqttAgent);
            entity.setStatus(OnboardedDeviceStatus.FAILED);
            entity.setLastError(errorMessage);
            entity.setUpdatedAt(now);
            repository.save(entity);
        } catch (Exception persistErr) {
            log.warn("Could not record failed onboarding state for {}: {}",
                    spec.serialNumber(), persistErr.getMessage());
        }
    }

    private boolean ensureChannel(ResolvedDeviceSpec spec) {
        if (existsInKepware(() -> channelService.getChannel(spec.kepwareChannel()))) {
            return false;
        }
        String description = "Auto-provisioned 1:1 channel for " + spec.deviceType()
                + " (" + spec.deviceName() + ", SN=" + spec.serialNumber() + ")";
        return createIdempotently(() -> channelService.createChannel(
                new CreateChannelRequest(spec.kepwareChannel(), description, spec.driver())));
    }

    private boolean ensureDevice(ResolvedDeviceSpec spec) {
        if (existsInKepware(() -> deviceService.getDevice(spec.kepwareChannel(), spec.kepwareDevice()))) {
            return false;
        }
        DeviceTemplate template = templateCatalog.findTemplate(spec.deviceType()).orElse(null);
        return createIdempotently(() -> deviceService.createDevice(new AssetDeviceRequest(
                spec.kepwareChannel(),
                spec.kepwareDevice(),
                spec.driver(),
                spec.deviceModel(),
                spec.deviceId(),
                template != null ? template.deviceScanMode() : null,
                template != null ? template.deviceScanRateMs() : null)));
    }

    private boolean ensureTagGroup(ResolvedDeviceSpec spec) {
        if (existsInKepware(() -> signalService.getGroup(
                spec.kepwareChannel(), spec.kepwareDevice(), spec.kepwareTagGroup()))) {
            return false;
        }
        return createIdempotently(() -> signalService.createGroup(new GroupSignalRequest(
                spec.kepwareChannel(),
                spec.kepwareDevice(),
                spec.kepwareTagGroup(),
                "Auto-provisioned monitored signals")));
    }

    private boolean ensureSignal(ResolvedDeviceSpec spec, ResolvedMetric metric) {
        if (existsInKepware(() -> signalService.getSignal(
                spec.kepwareChannel(), spec.kepwareDevice(), spec.kepwareTagGroup(), metric.kepwareTagName()))) {
            return false;
        }
        return createIdempotently(() -> signalService.createSignal(new SignalRequest(
                spec.kepwareChannel(),
                spec.kepwareDevice(),
                spec.kepwareTagGroup(),
                metric.kepwareTagName(),
                metric.kepwareAddress(),
                metric.dataType(),
                metric.readWriteAccess(),
                metric.scanRateMs(),
                metric.description())));
    }

    private void ensureMqttAgent(PublishMode mode, String agentName) {
        if (existsInKepware(() -> iotGatewayService.getMqttClient(agentName))) {
            return;
        }
        String topic = (mode == PublishMode.ON_CHANGE) ? props.onChangeTopic() : props.cycleTopic();
        PublishFormat format = (mode == PublishMode.ON_CHANGE) ? PublishFormat.NARROW : PublishFormat.WIDE;
        createIdempotently(() -> iotGatewayService.createMqttClient(new MqttClientRequest(
                agentName,
                "Auto-provisioned MQTT client (" + mode + ")",
                true,
                props.kepwareMqttBrokerUrl(),
                topic,
                1,
                mode,
                format,
                props.defaultPublishRateMs(),
                null,
                null,
                null)));
    }

    /**
     * The IoT item's mode only sets its "Send every scan" flag (CYCLE = on). A template can turn that off while
     * the device still uses the CYCLE agent (same agent, topic and format).
     */
    private PublishMode itemPublishMode(ResolvedDeviceSpec spec) {
        Boolean sendEveryScan = templateCatalog.findTemplate(spec.deviceType())
                .map(DeviceTemplate::sendEveryScan).orElse(null);
        if (sendEveryScan == null) {
            return spec.publishMode();
        }
        return sendEveryScan ? PublishMode.CYCLE : PublishMode.ON_CHANGE;
    }

    private boolean ensureIotItem(String mqttAgent, String serverTag, PublishMode mode, ResolvedMetric metric) {
        String itemName = IotGatewayService.iotItemName(serverTag);
        if (existsInKepware(() -> iotGatewayService.getIotItem(MQTT_CLIENTS_COLLECTION, mqttAgent, itemName))) {
            return false;
        }
        return createIdempotently(() -> iotGatewayService.createIotItem(
                MQTT_CLIENTS_COLLECTION,
                mqttAgent,
                new IotItemRequest(
                        serverTag,
                        true,
                        mode,
                        metric.scanRateMs(),
                        metric.deadbandPercent())));
    }

    private boolean existsInKepware(Runnable getter) {
        try {
            getter.run();
            return true;
        } catch (RestClientResponseException e) {
            if (e.getStatusCode().value() == 404) {
                return false;
            }
            throw e;
        }
    }

    private boolean createIdempotently(Runnable creator) {
        try {
            creator.run();
            return true;
        } catch (RestClientResponseException e) {
            if (isAlreadyExistsError(e)) {
                return false;
            }
            throw e;
        }
    }

    private static boolean isAlreadyExistsError(RestClientResponseException e) {
        int status = e.getStatusCode().value();
        if (status == 409) {
            return true;
        }
        if (status == 400) {
            String body = e.getResponseBodyAsString();
            if (body != null) {
                String lower = body.toLowerCase(Locale.ROOT);
                return lower.contains("already exists") || lower.contains("not unique") || lower.contains("duplicate");
            }
        }
        return false;
    }

    private String resolveMqttAgentName(PublishMode mode) {
        return mode == PublishMode.ON_CHANGE ? props.onChangeMqttAgentName() : props.cycleMqttAgentName();
    }

    private boolean deleteIfPresent(Runnable deleter) {
        try {
            deleter.run();
            return true;
        } catch (RestClientResponseException e) {
            if (e.getStatusCode().value() == 404) {
                return false;
            }
            throw e;
        }
    }

    private static String resolveIotItemName(OnboardedDeviceEntity entity, OnboardedMonitorEntity monitor) {
        if (monitor.getKepwareIotItemName() != null && !monitor.getKepwareIotItemName().isBlank()) {
            return monitor.getKepwareIotItemName();
        }
        String serverTag = entity.getKepwareChannel() + "." + entity.getKepwareDevice()
                + "." + entity.getKepwareTagGroup() + "." + monitor.getKepwareTagName();
        return IotGatewayService.iotItemName(serverTag);
    }

    private OnboardedDeviceEntity findDeviceEntityOrThrow(String serialNumber) {
        if (serialNumber == null || serialNumber.isBlank()) {
            throw new IllegalArgumentException("serialNumber must not be blank");
        }
        return repository.findBySerialNumberIgnoreCase(serialNumber.trim())
                .orElseThrow(() -> new NoSuchElementException(
                        "Onboarded device not found for serialNumber='" + serialNumber + "'"));
    }

    private static boolean matchesSearch(OnboardedDeviceEntity d, String query) {
        return containsIgnoreCase(d.getSerialNumber(), query)
                || containsIgnoreCase(d.getDeviceName(), query)
                || containsIgnoreCase(d.getDeviceType(), query)
                || containsIgnoreCase(d.getKepwareChannel(), query)
                || containsIgnoreCase(d.getKepwareDevice(), query);
    }

    private static boolean containsIgnoreCase(String value, String lowerQuery) {
        return value != null && value.toLowerCase(Locale.ROOT).contains(lowerQuery);
    }

    private static String trimToNull(String raw) {
        if (raw == null) {
            return null;
        }
        String trimmed = raw.trim();
        return trimmed.isEmpty() ? null : trimmed;
    }

    private static OnboardedDeviceResponse toResponse(OnboardedDeviceEntity entity) {
        List<MonitorSummary> monitors = entity.getMonitors().stream()
                .map(m -> new MonitorSummary(
                        m.getMetricName(),
                        m.getKepwareTagName(),
                        m.getKepwareAddress(),
                        m.getKepwareIotItemName(),
                        m.getDataType(),
                        m.getScanRateMs(),
                        m.getUnit(),
                        m.isEnabled()))
                .toList();

        return new OnboardedDeviceResponse(
                entity.getId(),
                entity.getSerialNumber(),
                entity.getDeviceType(),
                entity.getDeviceName(),
                entity.getDeviceAddress(),
                entity.getPublishMode(),
                entity.getStatus(),
                entity.getLastError(),
                entity.getKepwareChannel(),
                entity.getKepwareDevice(),
                entity.getKepwareTagGroup(),
                entity.getKepwareDriver(),
                entity.getKepwareMqttAgent(),
                monitors,
                entity.getCreatedAt(),
                entity.getUpdatedAt());
    }
}
