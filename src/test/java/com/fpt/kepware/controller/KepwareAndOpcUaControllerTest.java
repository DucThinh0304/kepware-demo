package com.fpt.kepware.controller;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.delete;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.put;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import java.time.Instant;
import java.util.List;
import java.util.Map;

import com.fpt.kepware.config.CacheConfig;
import com.fpt.kepware.config.CacheProperties;
import com.fpt.kepware.dto.AssetStatusResponse;
import com.fpt.kepware.dto.ChannelCreationResponse;
import com.fpt.kepware.dto.OpcUaTagReadResponse;
import com.fpt.kepware.dto.OpcUaTagWriteResponse;
import com.fpt.kepware.dto.PublishFormat;
import com.fpt.kepware.exception.GlobalExceptionHandler;
import com.fpt.kepware.exception.OpcUaException;
import com.fpt.kepware.service.ChannelService;
import com.fpt.kepware.service.DeviceService;
import com.fpt.kepware.service.IotGatewayService;
import com.fpt.kepware.service.OpcUaClientService;
import com.fpt.kepware.service.SignalService;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.cache.CacheManager;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

class KepwareAndOpcUaControllerTest {

    private ChannelService channelService;
    private DeviceService deviceService;
    private SignalService signalService;
    private IotGatewayService iotGatewayService;
    private OpcUaClientService opcUaClientService;
    private CacheManager cacheManager;
    private MockMvc mockMvc;

    @BeforeEach
    void setUp() {
        channelService = mock(ChannelService.class);
        deviceService = mock(DeviceService.class);
        signalService = mock(SignalService.class);
        iotGatewayService = mock(IotGatewayService.class);
        opcUaClientService = mock(OpcUaClientService.class);

        CacheProperties cacheProps = new CacheProperties(60, 500);
        cacheManager = new CacheConfig().cacheManager(cacheProps);

        mockMvc = MockMvcBuilders.standaloneSetup(
                        new ChannelController(channelService),
                        new AssetController(deviceService, opcUaClientService),
                        new SignalController(signalService),
                        new IotGatewayController(iotGatewayService, null),
                        new OpcUaController(opcUaClientService),
                        new CacheController(cacheManager, cacheProps))
                .setControllerAdvice(new GlobalExceptionHandler())
                .build();
    }

    @Test
    void channelControllerCrudAndValidation() throws Exception {
        when(channelService.getChannels()).thenReturn(List.of(Map.of("name", "DemoChannel")));
        when(channelService.getChannel("DemoChannel")).thenReturn(Map.of("name", "DemoChannel"));
        when(channelService.createChannel(any())).thenReturn(
                new ChannelCreationResponse("Channel created successfully", "DemoChannel", Map.of("name", "DemoChannel")));
        when(channelService.updateChannel(eq("DemoChannel"), any())).thenReturn(Map.of("name", "DemoChannel2"));

        mockMvc.perform(get("/api/channels"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$[0].name").value("DemoChannel"));

        mockMvc.perform(get("/api/channels/DemoChannel"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.name").value("DemoChannel"));

        String validBody = """
                {
                  "common.ALLTYPES_NAME": "DemoChannel",
                  "common.ALLTYPES_DESCRIPTION": "Sim",
                  "servermain.MULTIPLE_TYPES_DEVICE_DRIVER": "Simulator"
                }
                """;
        mockMvc.perform(post("/api/channels")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(validBody))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.channelName").value("DemoChannel"));

        // Blank name fails @Valid -> 400
        mockMvc.perform(post("/api/channels")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"common.ALLTYPES_NAME\":\"\",\"servermain.MULTIPLE_TYPES_DEVICE_DRIVER\":\"Simulator\"}"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.errorCode").value("VALIDATION_FAILED"));

        mockMvc.perform(put("/api/channels/DemoChannel")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(validBody))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.name").value("DemoChannel2"));

        mockMvc.perform(delete("/api/channels/DemoChannel"))
                .andExpect(status().isNoContent());
        verify(channelService).deleteChannel("DemoChannel");
    }

    @Test
    void assetControllerCrudAndOpcUaEnableDisableEndpoints() throws Exception {
        when(deviceService.getDevices("DemoChannel")).thenReturn(List.of(Map.of("name", "Device1")));
        when(deviceService.getDevice("DemoChannel", "Device1")).thenReturn(Map.of("name", "Device1"));
        when(deviceService.createDevice(any())).thenReturn(Map.of("name", "Device1"));
        when(deviceService.updateDevice(eq("Device1"), any())).thenReturn(Map.of("name", "Device1Renamed"));

        mockMvc.perform(get("/api/assets").param("channelName", "DemoChannel"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$[0].name").value("Device1"));

        mockMvc.perform(get("/api/assets/Device1").param("channelName", "DemoChannel"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.name").value("Device1"));

        String assetBody = """
                {
                  "channelName": "DemoChannel",
                  "assetName": "Device1",
                  "driver": "Simulator",
                  "deviceModel": 0,
                  "deviceId": "1"
                }
                """;
        mockMvc.perform(post("/api/assets")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(assetBody))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.name").value("Device1"));

        mockMvc.perform(put("/api/assets/Device1")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(assetBody))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.name").value("Device1Renamed"));

        mockMvc.perform(delete("/api/assets/Device1").param("channelName", "DemoChannel"))
                .andExpect(status().isNoContent());
        verify(deviceService).deleteDevice("DemoChannel", "Device1");

        // Requirement 9: OPC-UA status / enable / disable via _System._Enabled
        String enabledNode = "ns=2;s=DemoChannel.Device1._System._Enabled";
        when(opcUaClientService.getAssetStatus("DemoChannel", "Device1"))
                .thenReturn(new AssetStatusResponse("DemoChannel", "Device1", enabledNode, true, "Good", true));
        when(opcUaClientService.setAssetEnabled("DemoChannel", "Device1", false))
                .thenReturn(new AssetStatusResponse("DemoChannel", "Device1", enabledNode, false, "Good", true));
        when(opcUaClientService.setAssetEnabled("DemoChannel", "Device1", true))
                .thenReturn(new AssetStatusResponse("DemoChannel", "Device1", enabledNode, true, "Good", true));

        mockMvc.perform(get("/api/assets/Device1/status").param("channelName", "DemoChannel"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.enabled").value(true))
                .andExpect(jsonPath("$.nodeId").value(enabledNode));

        mockMvc.perform(put("/api/assets/Device1/disable").param("channelName", "DemoChannel"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.enabled").value(false));

        mockMvc.perform(put("/api/assets/Device1/enable").param("channelName", "DemoChannel"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.enabled").value(true));

        verify(opcUaClientService).setAssetEnabled("DemoChannel", "Device1", false);
        verify(opcUaClientService).setAssetEnabled("DemoChannel", "Device1", true);
    }

    @Test
    void signalControllerCrudAndPathBodyMismatchValidation() throws Exception {
        when(signalService.getGroups("DemoChannel", "Device1")).thenReturn(List.of(Map.of("name", "Sensors")));
        when(signalService.createGroup(any())).thenReturn(Map.of("name", "Sensors"));
        when(signalService.getSignals("DemoChannel", "Device1", "Sensors")).thenReturn(List.of(Map.of("name", "Temp")));
        when(signalService.createSignal(any())).thenReturn(Map.of("name", "Temp"));

        mockMvc.perform(get("/api/assets/Device1/signal-groups").param("channelName", "DemoChannel"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$[0].name").value("Sensors"));

        String groupBody = """
                {
                  "channelName": "DemoChannel",
                  "assetName": "Device1",
                  "groupName": "Sensors",
                  "description": "Group"
                }
                """;
        mockMvc.perform(post("/api/assets/Device1/signal-groups")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(groupBody))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.name").value("Sensors"));

        // Asset mismatch between URL path and JSON body -> 400
        mockMvc.perform(post("/api/assets/WrongDevice/signal-groups")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(groupBody))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.errorCode").value("INVALID_REQUEST"));

        mockMvc.perform(delete("/api/assets/Device1/signal-groups/Sensors").param("channelName", "DemoChannel"))
                .andExpect(status().isNoContent());
        verify(signalService).deleteGroup("DemoChannel", "Device1", "Sensors");

        // Signals under group
        mockMvc.perform(get("/api/assets/Device1/signal-groups/Sensors/signals").param("channelName", "DemoChannel"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$[0].name").value("Temp"));

        String signalBody = """
                {
                  "channelName": "DemoChannel",
                  "assetName": "Device1",
                  "groupName": "Sensors",
                  "signalName": "Temp",
                  "address": "R0001",
                  "dataType": 5,
                  "readWriteAccess": 1,
                  "scanRateMilliseconds": 1000
                }
                """;
        mockMvc.perform(post("/api/assets/Device1/signal-groups/Sensors/signals")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(signalBody))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.name").value("Temp"));

        // Group mismatch between URL path and body -> 400
        mockMvc.perform(put("/api/assets/Device1/signal-groups/OtherGroup/signals/Temp")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(signalBody))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.errorCode").value("INVALID_REQUEST"));

        mockMvc.perform(delete("/api/assets/Device1/signal-groups/Sensors/signals/Temp")
                        .param("channelName", "DemoChannel"))
                .andExpect(status().isNoContent());
        verify(signalService).deleteSignal("DemoChannel", "Device1", "Sensors", "Temp");
    }

    @Test
    void iotGatewayControllerMqttRestAndIotItemsCrud() throws Exception {
        when(iotGatewayService.createMqttClient(any())).thenReturn(Map.of("name", "MqttCycle"));
        when(iotGatewayService.createRestServer(any())).thenReturn(Map.of("name", "Rest1"));
        when(iotGatewayService.createIotItem(eq("mqtt_clients"), eq("MqttCycle"), any()))
                .thenReturn(Map.of("name", "Ch1_Dev1_Temp"));
        when(iotGatewayService.getIotItems("rest_servers", "Rest1")).thenReturn(List.of());

        String mqttBody = """
                {
                  "name": "MqttCycle",
                  "url": "tcp://127.0.0.1:1883",
                  "topic": "kepware/cycle",
                  "qos": 1,
                  "publishMode": "CYCLE",
                  "publishFormat": "WIDE",
                  "publishRateMs": 2000
                }
                """;
        mockMvc.perform(post("/api/iot-gateway/mqtt-clients")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(mqttBody))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.name").value("MqttCycle"));
        verify(iotGatewayService).createMqttClient(argThat(req -> req.publishFormat() == PublishFormat.WIDE));

        mockMvc.perform(delete("/api/iot-gateway/mqtt-clients/MqttCycle"))
                .andExpect(status().isNoContent());
        verify(iotGatewayService).deleteMqttClient("MqttCycle");

        String restBody = """
                {
                  "name": "Rest1",
                  "port": 39320,
                  "useHttps": false,
                  "enableWriteEndpoint": true
                }
                """;
        mockMvc.perform(post("/api/iot-gateway/rest-servers")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(restBody))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.name").value("Rest1"));

        String itemBody = """
                {
                  "serverTag": "Ch1.Dev1.Temp",
                  "enabled": true,
                  "publishMode": "ON_CHANGE",
                  "scanRateMs": 1000,
                  "deadbandPercent": 0.5
                }
                """;
        mockMvc.perform(post("/api/iot-gateway/mqtt-clients/MqttCycle/iot-items")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(itemBody))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.name").value("Ch1_Dev1_Temp"));

        mockMvc.perform(get("/api/iot-gateway/rest-servers/Rest1/iot-items"))
                .andExpect(status().isOk());

        // Invalid agentKind -> 400
        mockMvc.perform(get("/api/iot-gateway/unknown-kind/Agent1/iot-items"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.errorCode").value("INVALID_REQUEST"));
    }

    @Test
    void opcUaControllerStatusReadBatchReadWriteAndErrorHandling() throws Exception {
        Instant ts = Instant.parse("2026-12-03T10:00:00Z");
        String nodeId = "ns=2;s=DemoChannel.Device1.Sensors.Tag01_Temperature";

        when(opcUaClientService.getStatus()).thenReturn(Map.of(
                "enabled", true,
                "connected", true,
                "endpointUrl", "opc.tcp://127.0.0.1:49320"));
        when(opcUaClientService.readTag(nodeId, null, null, null))
                .thenReturn(new OpcUaTagReadResponse(nodeId, 42.5, "Float", "Good", true, ts, ts));
        when(opcUaClientService.readTags(List.of(nodeId)))
                .thenReturn(List.of(new OpcUaTagReadResponse(nodeId, 42.5, "Float", "Good", true, ts, ts)));
        when(opcUaClientService.writeTag(nodeId, null, null, null, 1500, null))
                .thenReturn(new OpcUaTagWriteResponse(nodeId, 1500, "UInt16", "Good", true));

        mockMvc.perform(get("/api/opcua/status"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.connected").value(true));

        mockMvc.perform(get("/api/opcua/tags").param("nodeId", nodeId))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.value").value(42.5))
                .andExpect(jsonPath("$.good").value(true));

        mockMvc.perform(post("/api/opcua/tags/read")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"nodeIds\":[\"" + nodeId + "\"]}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$[0].nodeId").value(nodeId));

        // Empty batch fails @NotEmpty -> 400
        mockMvc.perform(post("/api/opcua/tags/read")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"nodeIds\":[]}"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.errorCode").value("VALIDATION_FAILED"));

        mockMvc.perform(post("/api/opcua/tags/write")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"nodeId\":\"" + nodeId + "\",\"value\":1500}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.writtenValue").value(1500))
                .andExpect(jsonPath("$.dataType").value("UInt16"));

        // OPC-UA failure maps cleanly to 503 via GlobalExceptionHandler
        when(opcUaClientService.readTag("ns=2;s=Bad", null, null, null))
                .thenThrow(new OpcUaException(HttpStatus.SERVICE_UNAVAILABLE, "OPCUA_READ_FAILED", "Connection failed"));
        mockMvc.perform(get("/api/opcua/tags").param("nodeId", "ns=2;s=Bad"))
                .andExpect(status().isServiceUnavailable())
                .andExpect(jsonPath("$.errorCode").value("OPCUA_READ_FAILED"));
    }

    @Test
    void cacheControllerStatsEvictOneEvictAllAndUnknownCache() throws Exception {
        cacheManager.getCache(CacheConfig.CHANNELS).put("all", List.of("DemoChannel"));

        mockMvc.perform(get("/api/cache/stats"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.ttlSeconds").value(60))
                .andExpect(jsonPath("$.caches.channels").exists())
                .andExpect(jsonPath("$.caches.devices").exists());

        mockMvc.perform(delete("/api/cache/channels"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.cacheName").value("channels"));

        mockMvc.perform(delete("/api/cache/doesNotExist"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.errorCode").value("INVALID_REQUEST"));

        mockMvc.perform(delete("/api/cache"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.clearedCaches").value(CacheConfig.ALL_CACHES.size()));
    }
}
