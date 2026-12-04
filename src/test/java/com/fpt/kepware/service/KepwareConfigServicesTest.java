package com.fpt.kepware.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.List;
import java.util.Map;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.fpt.kepware.dto.AssetDeviceRequest;
import com.fpt.kepware.dto.ChannelCreationResponse;
import com.fpt.kepware.dto.CreateChannelRequest;
import com.fpt.kepware.dto.GroupSignalRequest;
import com.fpt.kepware.dto.IotItemRequest;
import com.fpt.kepware.dto.MqttClientRequest;
import com.fpt.kepware.dto.PublishFormat;
import com.fpt.kepware.dto.PublishMode;
import com.fpt.kepware.dto.RestServerRequest;
import com.fpt.kepware.dto.SignalRequest;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

class KepwareConfigServicesTest {

    private ObjectMapper mapper;
    private KepwareClient kepware;
    private ChannelService channelService;
    private DeviceService deviceService;
    private SignalService signalService;
    private IotGatewayService iotGatewayService;

    @BeforeEach
    void setUp() {
        mapper = new ObjectMapper();
        kepware = mock(KepwareClient.class);
        when(kepware.newBody(any())).thenAnswer(inv ->
                mapper.createObjectNode().put(KepwareClient.NAME, inv.getArgument(0, String.class)));

        channelService = new ChannelService(kepware);
        deviceService = new DeviceService(kepware);
        signalService = new SignalService(kepware);
        iotGatewayService = new IotGatewayService(kepware);
    }

    @Test
    void channelServiceCrudMapsKepwareProperties() {
        when(kepware.list("/project/channels/{channel}")).thenReturn(List.of(Map.of("common.ALLTYPES_NAME", "Ch1")));
        when(kepware.get("/project/channels/{channel}", "Ch1")).thenReturn(Map.of("common.ALLTYPES_NAME", "Ch1"));
        when(kepware.create(eq("/project/channels/{channel}"), any())).thenReturn(Map.of("common.ALLTYPES_NAME", "Ch1"));
        when(kepware.update(eq("/project/channels/{channel}"), any(), eq("Ch1")))
                .thenReturn(Map.of("common.ALLTYPES_NAME", "Ch1Renamed"));

        assertThat(channelService.getChannels()).isEqualTo(List.of(Map.of("common.ALLTYPES_NAME", "Ch1")));
        assertThat(channelService.getChannel("Ch1")).isEqualTo(Map.of("common.ALLTYPES_NAME", "Ch1"));

        ChannelCreationResponse created = channelService.createChannel(
                new CreateChannelRequest("Ch1", "Simulator channel", "Simulator"));
        assertThat(created.channelName()).isEqualTo("Ch1");
        assertThat(created.message()).contains("created");

        ArgumentCaptor<ObjectNode> createBody = ArgumentCaptor.forClass(ObjectNode.class);
        verify(kepware).create(eq("/project/channels/{channel}"), createBody.capture());
        assertThat(createBody.getValue().get("common.ALLTYPES_NAME").asText()).isEqualTo("Ch1");
        assertThat(createBody.getValue().get("common.ALLTYPES_DESCRIPTION").asText()).isEqualTo("Simulator channel");
        assertThat(createBody.getValue().get("servermain.MULTIPLE_TYPES_DEVICE_DRIVER").asText()).isEqualTo("Simulator");

        // Update with null description omits DESCRIPTION key
        channelService.updateChannel("Ch1", new CreateChannelRequest("Ch1Renamed", null, "Simulator"));
        ArgumentCaptor<ObjectNode> updateBody = ArgumentCaptor.forClass(ObjectNode.class);
        verify(kepware).update(eq("/project/channels/{channel}"), updateBody.capture(), eq("Ch1"));
        assertThat(updateBody.getValue().get("common.ALLTYPES_NAME").asText()).isEqualTo("Ch1Renamed");
        assertThat(updateBody.getValue().has("common.ALLTYPES_DESCRIPTION")).isFalse();

        channelService.deleteChannel("Ch1Renamed");
        verify(kepware).delete("/project/channels/{channel}", "Ch1Renamed");
    }

    @Test
    void deviceServiceCrudMapsDriverModelDefaultAndDeviceId() {
        String uri = "/project/channels/{channel}/devices/{device}";
        when(kepware.list(uri, "Ch1")).thenReturn(List.of());
        when(kepware.get(uri, "Ch1", "Dev1")).thenReturn(Map.of("common.ALLTYPES_NAME", "Dev1"));

        deviceService.getDevices("Ch1");
        deviceService.getDevice("Ch1", "Dev1");

        // Null deviceModel defaults to 0
        deviceService.createDevice(new AssetDeviceRequest("Ch1", "Dev1", "Simulator", null, "1"));
        ArgumentCaptor<ObjectNode> createBody = ArgumentCaptor.forClass(ObjectNode.class);
        verify(kepware).create(eq(uri), createBody.capture(), eq("Ch1"));
        assertThat(createBody.getValue().get("common.ALLTYPES_NAME").asText()).isEqualTo("Dev1");
        assertThat(createBody.getValue().get("servermain.MULTIPLE_TYPES_DEVICE_DRIVER").asText()).isEqualTo("Simulator");
        assertThat(createBody.getValue().get("servermain.DEVICE_MODEL").asInt()).isEqualTo(0);
        assertThat(createBody.getValue().get("servermain.DEVICE_ID_STRING").asText()).isEqualTo("1");

        // Explicit deviceModel on update
        deviceService.updateDevice("Dev1", new AssetDeviceRequest("Ch1", "Dev1New", "Simulator", 2, "10"));
        ArgumentCaptor<ObjectNode> updateBody = ArgumentCaptor.forClass(ObjectNode.class);
        verify(kepware).update(eq(uri), updateBody.capture(), eq("Ch1"), eq("Dev1"));
        assertThat(updateBody.getValue().get("servermain.DEVICE_MODEL").asInt()).isEqualTo(2);
        assertThat(updateBody.getValue().get("servermain.DEVICE_ID_STRING").asText()).isEqualTo("10");

        deviceService.deleteDevice("Ch1", "Dev1New");
        verify(kepware).delete(uri, "Ch1", "Dev1New");
    }

    @Test
    void signalServiceCrudMapsGroupsAndOptionalTagProperties() {
        String groupUri = "/project/channels/{channel}/devices/{device}/tag_groups/{group}";
        String tagUri = groupUri + "/tags/{tag}";

        signalService.getGroups("Ch1", "Dev1");
        verify(kepware).list(groupUri, "Ch1", "Dev1");

        signalService.getGroup("Ch1", "Dev1", "Sensors");
        verify(kepware).get(groupUri, "Ch1", "Dev1", "Sensors");

        signalService.createGroup(new GroupSignalRequest("Ch1", "Dev1", "Sensors", "All sensors"));
        ArgumentCaptor<ObjectNode> groupBody = ArgumentCaptor.forClass(ObjectNode.class);
        verify(kepware).create(eq(groupUri), groupBody.capture(), eq("Ch1"), eq("Dev1"));
        assertThat(groupBody.getValue().get("common.ALLTYPES_NAME").asText()).isEqualTo("Sensors");
        assertThat(groupBody.getValue().get("common.ALLTYPES_DESCRIPTION").asText()).isEqualTo("All sensors");

        signalService.updateGroup("Sensors", new GroupSignalRequest("Ch1", "Dev1", "SensorsV2", null));
        ArgumentCaptor<ObjectNode> groupUpdateBody = ArgumentCaptor.forClass(ObjectNode.class);
        verify(kepware).update(eq(groupUri), groupUpdateBody.capture(), eq("Ch1"), eq("Dev1"), eq("Sensors"));
        assertThat(groupUpdateBody.getValue().has("common.ALLTYPES_DESCRIPTION")).isFalse();

        signalService.deleteGroup("Ch1", "Dev1", "SensorsV2");
        verify(kepware).delete(groupUri, "Ch1", "Dev1", "SensorsV2");

        // Signal with all optional fields populated
        signalService.getSignals("Ch1", "Dev1", "Sensors");
        verify(kepware).list(tagUri, "Ch1", "Dev1", "Sensors");

        signalService.getSignal("Ch1", "Dev1", "Sensors", "Temp");
        verify(kepware).get(tagUri, "Ch1", "Dev1", "Sensors", "Temp");

        signalService.createSignal(new SignalRequest(
                "Ch1", "Dev1", "Sensors", "Temp", "R0001", 8, 1, 500, "Temperature"));
        ArgumentCaptor<ObjectNode> tagCreateBody = ArgumentCaptor.forClass(ObjectNode.class);
        verify(kepware).create(eq(tagUri), tagCreateBody.capture(), eq("Ch1"), eq("Dev1"), eq("Sensors"));
        assertThat(tagCreateBody.getValue().get("common.ALLTYPES_NAME").asText()).isEqualTo("Temp");
        assertThat(tagCreateBody.getValue().get("servermain.TAG_ADDRESS").asText()).isEqualTo("R0001");
        assertThat(tagCreateBody.getValue().get("servermain.TAG_DATA_TYPE").asInt()).isEqualTo(8);
        assertThat(tagCreateBody.getValue().get("servermain.TAG_READ_WRITE_ACCESS").asInt()).isEqualTo(1);
        assertThat(tagCreateBody.getValue().get("servermain.TAG_SCAN_RATE_MILLISECONDS").asInt()).isEqualTo(500);
        assertThat(tagCreateBody.getValue().get("common.ALLTYPES_DESCRIPTION").asText()).isEqualTo("Temperature");

        // Signal update with null optional fields omits them so Kepware keeps defaults
        signalService.updateSignal("Temp", new SignalRequest(
                "Ch1", "Dev1", "Sensors", "Temp2", "R0002", null, null, null, null));
        ArgumentCaptor<ObjectNode> tagUpdateBody = ArgumentCaptor.forClass(ObjectNode.class);
        verify(kepware).update(eq(tagUri), tagUpdateBody.capture(), eq("Ch1"), eq("Dev1"), eq("Sensors"), eq("Temp"));
        assertThat(tagUpdateBody.getValue().get("servermain.TAG_ADDRESS").asText()).isEqualTo("R0002");
        assertThat(tagUpdateBody.getValue().has("servermain.TAG_DATA_TYPE")).isFalse();
        assertThat(tagUpdateBody.getValue().has("servermain.TAG_SCAN_RATE_MILLISECONDS")).isFalse();

        signalService.deleteSignal("Ch1", "Dev1", "Sensors", "Temp2");
        verify(kepware).delete(tagUri, "Ch1", "Dev1", "Sensors", "Temp2");
    }

    @Test
    void iotGatewayServiceMapsCycleAndOnChangeMqttClientsRestServersAndIotItems() {
        String mqttUri = "/project/_iot_gateway/mqtt_clients/{agent}";
        String restUri = "/project/_iot_gateway/rest_servers/{agent}";
        String itemUri = "/project/_iot_gateway/{agents}/{agent}/iot_items/{item}";

        // 1. MQTT Client in CYCLE mode + WIDE format -> publish type 0, publish format 1
        iotGatewayService.createMqttClient(new MqttClientRequest(
                "MqttCycle", "Cycle publisher", true, "tcp://127.0.0.1:1883", "kepware/cycle",
                1, PublishMode.CYCLE, PublishFormat.WIDE, 2000, "cid-1", "u", "p"));
        ArgumentCaptor<ObjectNode> mqttCycleBody = ArgumentCaptor.forClass(ObjectNode.class);
        verify(kepware).create(eq(mqttUri), mqttCycleBody.capture());
        assertThat(mqttCycleBody.getValue().get("iot_gateway.AGENTTYPES_TYPE").asText()).isEqualTo("MQTT Client");
        assertThat(mqttCycleBody.getValue().get("iot_gateway.AGENTTYPES_PUBLISH_TYPE").asInt()).isEqualTo(0);
        assertThat(mqttCycleBody.getValue().get("iot_gateway.AGENTTYPES_PUBLISH_FORMAT").asInt()).isEqualTo(1);
        assertThat(mqttCycleBody.getValue().get("iot_gateway.AGENTTYPES_RATE_MS").asInt()).isEqualTo(2000);
        assertThat(mqttCycleBody.getValue().get("iot_gateway.MQTT_CLIENT_TOPIC").asText()).isEqualTo("kepware/cycle");

        // 2. MQTT Client update in ON_CHANGE mode + null format -> publish type 1, publish format omitted
        iotGatewayService.updateMqttClient("MqttCycle", new MqttClientRequest(
                "MqttOnChange", null, true, "tcp://127.0.0.1:1883", "kepware/onchange",
                1, PublishMode.ON_CHANGE, null, null, null, null, null));
        ArgumentCaptor<ObjectNode> mqttOnChangeBody = ArgumentCaptor.forClass(ObjectNode.class);
        verify(kepware).update(eq(mqttUri), mqttOnChangeBody.capture(), eq("MqttCycle"));
        assertThat(mqttOnChangeBody.getValue().get("iot_gateway.AGENTTYPES_PUBLISH_TYPE").asInt()).isEqualTo(1);
        assertThat(mqttOnChangeBody.getValue().has("iot_gateway.AGENTTYPES_PUBLISH_FORMAT")).isFalse();
        assertThat(mqttOnChangeBody.getValue().has("iot_gateway.AGENTTYPES_RATE_MS")).isFalse();

        // 2b. MQTT Client update with NARROW format -> publish format 0
        iotGatewayService.updateMqttClient("MqttOnChange", new MqttClientRequest(
                "MqttOnChange", null, true, "tcp://127.0.0.1:1883", "kepware/onchange",
                1, PublishMode.CYCLE, PublishFormat.NARROW, 1000, null, null, null));
        ArgumentCaptor<ObjectNode> mqttNarrowBody = ArgumentCaptor.forClass(ObjectNode.class);
        verify(kepware).update(eq(mqttUri), mqttNarrowBody.capture(), eq("MqttOnChange"));
        assertThat(mqttNarrowBody.getValue().get("iot_gateway.AGENTTYPES_PUBLISH_FORMAT").asInt()).isEqualTo(0);

        // 3. REST Server creation -> AGENTTYPES_TYPE = "REST Server"
        iotGatewayService.createRestServer(new RestServerRequest(
                "Rest1", "HTTP server", true, "127.0.0.1", 39320, false, true, true));
        ArgumentCaptor<ObjectNode> restBody = ArgumentCaptor.forClass(ObjectNode.class);
        verify(kepware).create(eq(restUri), restBody.capture());
        assertThat(restBody.getValue().get("iot_gateway.AGENTTYPES_TYPE").asText()).isEqualTo("REST Server");
        assertThat(restBody.getValue().get("iot_gateway.REST_SERVER_PORT_NUMBER").asInt()).isEqualTo(39320);
        assertThat(restBody.getValue().get("iot_gateway.REST_SERVER_ENABLE_WRITE_ENDPOINT").asBoolean()).isTrue();

        // 4. IoT Item name derivation & CYCLE vs ON_CHANGE mapping
        assertThat(IotGatewayService.iotItemName("Ch1.Dev1.Sensors.Temp")).isEqualTo("Ch1_Dev1_Sensors_Temp");
        assertThat(IotGatewayService.iotItemName("_System.Tag")).isEqualTo("System_Tag");

        iotGatewayService.createIotItem("mqtt_clients", "MqttCycle",
                new IotItemRequest("Ch1.Dev1.Sensors.Temp", true, PublishMode.CYCLE, 1000, 0.0));
        ArgumentCaptor<ObjectNode> itemCycleBody = ArgumentCaptor.forClass(ObjectNode.class);
        verify(kepware).create(eq(itemUri), itemCycleBody.capture(), eq("mqtt_clients"), eq("MqttCycle"));
        assertThat(itemCycleBody.getValue().get("common.ALLTYPES_NAME").asText()).isEqualTo("Ch1_Dev1_Sensors_Temp");
        assertThat(itemCycleBody.getValue().get("iot_gateway.IOT_ITEM_SEND_EVERY_SCAN").asBoolean()).isTrue();
        assertThat(itemCycleBody.getValue().get("iot_gateway.IOT_ITEM_SCAN_RATE_MS").asInt()).isEqualTo(1000);

        iotGatewayService.updateIotItem("mqtt_clients", "MqttOnChange", "Ch1_Dev1_Sensors_Temp",
                new IotItemRequest("Ch1.Dev1.Sensors.Temp", true, PublishMode.ON_CHANGE, 500, 0.5));
        ArgumentCaptor<ObjectNode> itemOnChangeBody = ArgumentCaptor.forClass(ObjectNode.class);
        verify(kepware).update(eq(itemUri), itemOnChangeBody.capture(),
                eq("mqtt_clients"), eq("MqttOnChange"), eq("Ch1_Dev1_Sensors_Temp"));
        assertThat(itemOnChangeBody.getValue().get("iot_gateway.IOT_ITEM_SEND_EVERY_SCAN").asBoolean()).isFalse();
        assertThat(itemOnChangeBody.getValue().get("iot_gateway.IOT_ITEM_DEADBAND_PERCENT").asDouble()).isEqualTo(0.5);

        iotGatewayService.deleteIotItem("mqtt_clients", "MqttOnChange", "Ch1_Dev1_Sensors_Temp");
        verify(kepware).delete(itemUri, "mqtt_clients", "MqttOnChange", "Ch1_Dev1_Sensors_Temp");
    }
}
