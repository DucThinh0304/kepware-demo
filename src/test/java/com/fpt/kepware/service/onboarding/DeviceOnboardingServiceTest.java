package com.fpt.kepware.service.onboarding;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.StringReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.HashSet;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Set;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fpt.kepware.config.OnboardingProperties;
import com.fpt.kepware.dto.AssetDeviceRequest;
import com.fpt.kepware.dto.ChannelCreationResponse;
import com.fpt.kepware.dto.CreateChannelRequest;
import com.fpt.kepware.dto.GroupSignalRequest;
import com.fpt.kepware.dto.IotItemRequest;
import com.fpt.kepware.dto.MqttClientRequest;
import com.fpt.kepware.dto.PublishMode;
import com.fpt.kepware.dto.SignalRequest;
import com.fpt.kepware.dto.onboarding.DeviceDeletionResult;
import com.fpt.kepware.dto.onboarding.DeviceProvisioningResult;
import com.fpt.kepware.dto.onboarding.DeviceProvisioningResult.Action;
import com.fpt.kepware.dto.onboarding.OnboardedDeviceStatus;
import com.fpt.kepware.dto.onboarding.OnboardingImportResponse;
import com.fpt.kepware.repository.OnboardedDeviceRepository;
import com.fpt.kepware.service.ChannelService;
import com.fpt.kepware.service.DeviceService;
import com.fpt.kepware.service.DeviceSnapshotCache;
import com.fpt.kepware.service.InfluxDbTelemetryService;
import com.fpt.kepware.service.IotGatewayService;
import com.fpt.kepware.service.KepwarePayloadParser.DeviceKey;
import com.fpt.kepware.service.KepwarePayloadParser.TagReading;
import com.fpt.kepware.service.SignalService;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.HttpHeaders;
import org.springframework.web.client.RestClientResponseException;

@SpringBootTest
class DeviceOnboardingServiceTest {

    @TempDir
    Path tempDir;

    @Autowired
    private OnboardedDeviceRepository repository;

    private ChannelService channelService;
    private DeviceService deviceService;
    private SignalService signalService;
    private IotGatewayService iotGatewayService;
    private DeviceRegistryCache registryCache;
    private DeviceSnapshotCache snapshotCache;
    private DeviceOnboardingService service;

    private final Set<String> kepwareChannels = new HashSet<>();
    private final Set<String> kepwareDevices = new HashSet<>();
    private final Set<String> kepwareGroups = new HashSet<>();
    private final Set<String> kepwareSignals = new HashSet<>();
    private final Set<String> kepwareAgents = new HashSet<>();
    private final Set<String> kepwareItems = new HashSet<>();

    @BeforeEach
    void setUp() {
        repository.deleteAll();
        kepwareChannels.clear();
        kepwareDevices.clear();
        kepwareGroups.clear();
        kepwareSignals.clear();
        kepwareAgents.clear();
        kepwareItems.clear();

        channelService = mock(ChannelService.class);
        deviceService = mock(DeviceService.class);
        signalService = mock(SignalService.class);
        iotGatewayService = mock(IotGatewayService.class);
        InfluxDbTelemetryService influxDb = mock(InfluxDbTelemetryService.class);

        stubInMemoryKepware();

        OnboardingProperties props = new OnboardingProperties(
                tempDir.toString(),
                true,
                "Monitored",
                PublishMode.CYCLE,
                1000,
                1000,
                "tcp://127.0.0.1:1883",
                "AutoMqttCycle",
                "kepware/cycle",
                "AutoMqttOnChange",
                "kepware/onchange");
        DeviceTemplateCatalog catalog = new DeviceTemplateCatalog(props, new ObjectMapper());
        catalog.loadTemplates();

        registryCache = new DeviceRegistryCache(repository);
        snapshotCache = new DeviceSnapshotCache();
        service = new DeviceOnboardingService(
                props,
                new OnboardingCsvParser(),
                catalog,
                channelService,
                deviceService,
                signalService,
                iotGatewayService,
                repository,
                registryCache,
                influxDb,
                snapshotCache);
    }

    @Test
    void dryRunPreviewsWithoutMutatingKepwareOrDatabaseThenLiveImportCreatesOneChannelPerDeviceAndIsIdempotent()
            throws Exception {
        String initialCsv = """
                device_type,serial_number,device_name,monitors,publish_mode
                Pump,SN-PUMP-101,Pump Alpha,"temperature;pressure",CYCLE
                CNC_Machine,SN-CNC-202,CNC Beta,"temperature;spindle_speed;vibration",ON_CHANGE
                """;

        // 1. Dry-run preview: plans 2 creations, makes ZERO Kepware or DB writes
        OnboardingImportResponse preview = service.importCsv(new StringReader(initialCsv), true);
        assertThat(preview.dryRun()).isTrue();
        assertThat(preview.created()).isEqualTo(2);
        assertThat(preview.failed()).isZero();
        assertThat(preview.results()).extracting(DeviceProvisioningResult::action)
                .containsExactly(Action.PLANNED_CREATE, Action.PLANNED_CREATE);
        assertThat(preview.results()).extracting(DeviceProvisioningResult::kepwareChannel)
                .containsExactly("SN-PUMP-101", "SN-CNC-202");
        assertThat(repository.count()).isZero();
        verify(channelService, never()).createChannel(any());

        // 2. Live import: creates 2 distinct 1:1 channels named after serial_number, 1 device each, 5 total tags/IoT items
        OnboardingImportResponse created = service.importCsv(new StringReader(initialCsv), false);
        assertThat(created.dryRun()).isFalse();
        assertThat(created.created()).isEqualTo(2);
        assertThat(created.failed()).isZero();
        assertThat(kepwareChannels).containsExactlyInAnyOrder("SN-PUMP-101", "SN-CNC-202");
        assertThat(kepwareDevices).containsExactlyInAnyOrder("SN-PUMP-101.Pump_Alpha", "SN-CNC-202.CNC_Beta");
        assertThat(kepwareSignals).hasSize(5);
        assertThat(kepwareAgents).containsExactlyInAnyOrder("AutoMqttCycle", "AutoMqttOnChange");
        assertThat(kepwareItems).hasSize(5);

        // PostgreSQL + DeviceRegistryCache updated with exact per-device expected tag counts (2 and 3)
        assertThat(repository.count()).isEqualTo(2);
        assertThat(registryCache.findByDeviceKey(new DeviceKey("SN-PUMP-101", "Pump_Alpha")))
                .isPresent()
                .get()
                .satisfies(meta -> {
                    assertThat(meta.serialNumber()).isEqualTo("SN-PUMP-101");
                    assertThat(meta.deviceType()).isEqualTo("Pump");
                    assertThat(meta.deviceName()).isEqualTo("Pump Alpha");
                    assertThat(meta.expectedTagCount()).isEqualTo(2);
                });
        assertThat(registryCache.findByDeviceKey(new DeviceKey("SN-CNC-202", "CNC_Beta")))
                .isPresent()
                .get()
                .extracting(DeviceRegistryCache.RegisteredDeviceMeta::expectedTagCount)
                .isEqualTo(3);

        // 3. Re-uploading identical CSV is idempotent (UNCHANGED, no duplicate Kepware creates)
        OnboardingImportResponse repeat = service.importCsv(new StringReader(initialCsv), false);
        assertThat(repeat.unchanged()).isEqualTo(2);
        assertThat(repeat.created()).isZero();
        assertThat(repeat.updated()).isZero();
        verify(channelService, times(2)).createChannel(any());
        verify(signalService, times(5)).createSignal(any());

        // 4. Adding a new monitor + renaming display name updates Pump Alpha cleanly without creating a new channel/device
        String updatedCsv = """
                device_type,serial_number,device_name,monitors,publish_mode
                Pump,SN-PUMP-101,Pump Alpha Renamed,"temperature;pressure;flow_rate",CYCLE
                """;
        OnboardingImportResponse updated = service.importCsv(new StringReader(updatedCsv), false);
        assertThat(updated.updated()).isEqualTo(1);
        DeviceProvisioningResult pumpUpdate = updated.results().getFirst();
        assertThat(pumpUpdate.action()).isEqualTo(Action.UPDATED);
        assertThat(pumpUpdate.kepwareChannel()).isEqualTo("SN-PUMP-101");
        assertThat(pumpUpdate.kepwareDevice()).isEqualTo("Pump_Alpha");
        assertThat(pumpUpdate.monitorsCreated()).containsExactly("flow_rate");
        assertThat(pumpUpdate.monitorsExisting()).containsExactly("temperature", "pressure");

        assertThat(registryCache.findByDeviceKey(new DeviceKey("SN-PUMP-101", "Pump_Alpha")))
                .isPresent()
                .get()
                .satisfies(meta -> {
                    assertThat(meta.deviceName()).isEqualTo("Pump Alpha Renamed");
                    assertThat(meta.expectedTagCount()).isEqualTo(3);
                });
    }

    @Test
    void isolatesPerRowFailuresWithoutAbortingValidDevices() throws Exception {
        String mixedCsv = """
                device_type,serial_number,device_name,monitors
                Modbus_Pump,SN-MOD-NO-IP,Pump Missing Address,temperature
                Pump,SN-PUMP-OK,Good Pump,temperature
                """;

        OnboardingImportResponse res = service.importCsv(new StringReader(mixedCsv), false);
        assertThat(res.created()).isEqualTo(1);
        assertThat(res.failed()).isEqualTo(1);
        assertThat(res.results().get(0).action()).isEqualTo(Action.FAILED);
        assertThat(res.results().get(0).error()).contains("device_address");
        assertThat(res.results().get(1).action()).isEqualTo(Action.CREATED);
        assertThat(service.getDeviceBySerial("SN-PUMP-OK").status()).isEqualTo(OnboardedDeviceStatus.PROVISIONED);
    }

    @Test
    void deletesOnboardedDeviceFromKepwareDbAndCachesWhileKeepingSharedMqttAgent() throws Exception {
        String csv = """
                device_type,serial_number,device_name,monitors,publish_mode
                Pump,SN-PUMP-101,Pump Alpha,"temperature;pressure",CYCLE
                Pump,SN-PUMP-202,Pump Beta,"temperature",CYCLE
                Pump,SN-PUMP-303,Pump Gamma,"temperature",CYCLE
                """;
        service.importCsv(new StringReader(csv), false);

        DeviceKey pump1Key = new DeviceKey("SN-PUMP-101", "Pump_Alpha");
        DeviceKey pump2Key = new DeviceKey("SN-PUMP-202", "Pump_Beta");
        snapshotCache.mergeAndGetSnapshot(
                pump1Key, List.of(new TagReading("temperature", 55.0, true, 1_700_000_000_000L)), 1_700_000_000_000L);
        snapshotCache.mergeAndGetSnapshot(
                pump2Key, List.of(new TagReading("temperature", 60.0, true, 1_700_000_000_000L)), 1_700_000_000_000L);

        // 1. Full delete (deleteFromKepware=true): deletes IoT items + 1:1 channel, leaves shared MQTT agent intact
        DeviceDeletionResult deleted = service.deleteDevice("sn-pump-101", true);
        assertThat(deleted.serialNumber()).isEqualTo("SN-PUMP-101");
        assertThat(deleted.kepwareChannel()).isEqualTo("SN-PUMP-101");
        assertThat(deleted.kepwareDevice()).isEqualTo("Pump_Alpha");
        assertThat(deleted.deleteFromKepware()).isTrue();
        assertThat(deleted.kepwareChannelDeleted()).isTrue();
        assertThat(deleted.deletedIotItems()).containsExactlyInAnyOrder(
                "SN-PUMP-101_Pump_Alpha_Monitored_temperature",
                "SN-PUMP-101_Pump_Alpha_Monitored_pressure");
        assertThat(deleted.warnings()).isEmpty();

        assertThat(kepwareChannels).doesNotContain("SN-PUMP-101");
        assertThat(kepwareItems).noneMatch(item -> item.contains("SN-PUMP-101"));
        assertThat(kepwareAgents).contains("AutoMqttCycle");
        verify(iotGatewayService, never()).deleteMqttClient(any());
        assertThat(repository.findBySerialNumberIgnoreCase("SN-PUMP-101")).isEmpty();
        assertThat(registryCache.findByDeviceKey(pump1Key)).isEmpty();
        assertThat(snapshotCache.getSnapshot(pump1Key)).isEmpty();

        // 2. Tolerates already-missing Kepware objects (404)
        kepwareChannels.remove("SN-PUMP-202");
        kepwareItems.remove("AutoMqttCycle:SN-PUMP-202_Pump_Beta_Monitored_temperature");
        DeviceDeletionResult missingInKepware = service.deleteDevice("SN-PUMP-202", true);
        assertThat(missingInKepware.kepwareChannelDeleted()).isFalse();
        assertThat(missingInKepware.deletedIotItems()).isEmpty();
        assertThat(missingInKepware.warnings()).hasSize(2);
        assertThat(repository.findBySerialNumberIgnoreCase("SN-PUMP-202")).isEmpty();
        assertThat(registryCache.findByDeviceKey(pump2Key)).isEmpty();
        assertThat(snapshotCache.getSnapshot(pump2Key)).isEmpty();

        // 3. DB-only delete (deleteFromKepware=false) leaves Kepware objects untouched
        DeviceDeletionResult dbOnly = service.deleteDevice("SN-PUMP-303", false);
        assertThat(dbOnly.deleteFromKepware()).isFalse();
        assertThat(dbOnly.kepwareChannelDeleted()).isFalse();
        assertThat(dbOnly.deletedIotItems()).isEmpty();
        assertThat(kepwareChannels).contains("SN-PUMP-303");
        assertThat(kepwareItems).contains("AutoMqttCycle:SN-PUMP-303_Pump_Gamma_Monitored_temperature");
        assertThat(repository.findBySerialNumberIgnoreCase("SN-PUMP-303")).isEmpty();

        // 4. Unknown serialNumber throws NoSuchElementException
        assertThatThrownBy(() -> service.deleteDevice("SN-UNKNOWN", true))
                .isInstanceOf(NoSuchElementException.class)
                .hasMessageContaining("SN-UNKNOWN");
    }

    private void stubInMemoryKepware() {
        when(channelService.getChannel(any())).thenAnswer(inv -> {
            String ch = inv.getArgument(0);
            if (!kepwareChannels.contains(ch)) {
                throw notFound();
            }
            return ch;
        });
        when(channelService.createChannel(any(CreateChannelRequest.class))).thenAnswer(inv -> {
            CreateChannelRequest req = inv.getArgument(0);
            kepwareChannels.add(req.name());
            return new ChannelCreationResponse("ok", req.name(), req);
        });
        doAnswer(inv -> {
            String ch = inv.getArgument(0);
            if (!kepwareChannels.remove(ch)) {
                throw notFound();
            }
            return null;
        }).when(channelService).deleteChannel(any());

        when(deviceService.getDevice(any(), any())).thenAnswer(inv -> {
            String key = inv.getArgument(0) + "." + inv.getArgument(1);
            if (!kepwareDevices.contains(key)) {
                throw notFound();
            }
            return key;
        });
        when(deviceService.createDevice(any(AssetDeviceRequest.class))).thenAnswer(inv -> {
            AssetDeviceRequest req = inv.getArgument(0);
            String key = req.channelName() + "." + req.assetName();
            kepwareDevices.add(key);
            return key;
        });

        when(signalService.getGroup(any(), any(), any())).thenAnswer(inv -> {
            String key = inv.getArgument(0) + "." + inv.getArgument(1) + "." + inv.getArgument(2);
            if (!kepwareGroups.contains(key)) {
                throw notFound();
            }
            return key;
        });
        when(signalService.createGroup(any(GroupSignalRequest.class))).thenAnswer(inv -> {
            GroupSignalRequest req = inv.getArgument(0);
            String key = req.channelName() + "." + req.assetName() + "." + req.groupName();
            kepwareGroups.add(key);
            return key;
        });

        when(signalService.getSignal(any(), any(), any(), any())).thenAnswer(inv -> {
            String key = inv.getArgument(0) + "." + inv.getArgument(1) + "." + inv.getArgument(2) + "." + inv.getArgument(3);
            if (!kepwareSignals.contains(key)) {
                throw notFound();
            }
            return key;
        });
        when(signalService.createSignal(any(SignalRequest.class))).thenAnswer(inv -> {
            SignalRequest req = inv.getArgument(0);
            String key = req.channelName() + "." + req.assetName() + "." + req.groupName() + "." + req.signalName();
            kepwareSignals.add(key);
            return key;
        });

        when(iotGatewayService.getMqttClient(any())).thenAnswer(inv -> {
            String name = inv.getArgument(0);
            if (!kepwareAgents.contains(name)) {
                throw notFound();
            }
            return name;
        });
        when(iotGatewayService.createMqttClient(any(MqttClientRequest.class))).thenAnswer(inv -> {
            MqttClientRequest req = inv.getArgument(0);
            kepwareAgents.add(req.name());
            return req.name();
        });

        when(iotGatewayService.getIotItem(eq("mqtt_clients"), any(), any())).thenAnswer(inv -> {
            String key = inv.getArgument(1) + ":" + inv.getArgument(2);
            if (!kepwareItems.contains(key)) {
                throw notFound();
            }
            return key;
        });
        when(iotGatewayService.createIotItem(eq("mqtt_clients"), any(), any(IotItemRequest.class))).thenAnswer(inv -> {
            String agent = inv.getArgument(1);
            IotItemRequest req = inv.getArgument(2);
            String key = agent + ":" + IotGatewayService.iotItemName(req.serverTag());
            kepwareItems.add(key);
            return key;
        });
        doAnswer(inv -> {
            String agent = inv.getArgument(1);
            String itemName = inv.getArgument(2);
            String key = agent + ":" + itemName;
            if (!kepwareItems.remove(key)) {
                throw notFound();
            }
            return null;
        }).when(iotGatewayService).deleteIotItem(eq("mqtt_clients"), any(), any());
    }

    private static RestClientResponseException notFound() {
        return new RestClientResponseException(
                "Not Found", 404, "Not Found", HttpHeaders.EMPTY, new byte[0], StandardCharsets.UTF_8);
    }
}
