package com.fpt.kepware.service;

import static com.fpt.kepware.service.KepwareClient.DESCRIPTION;

import com.fasterxml.jackson.databind.node.ObjectNode;
import com.fpt.kepware.config.CacheConfig;
import com.fpt.kepware.dto.IotItemRequest;
import com.fpt.kepware.dto.MqttClientRequest;
import com.fpt.kepware.dto.PublishFormat;
import com.fpt.kepware.dto.PublishMode;
import com.fpt.kepware.dto.RestServerRequest;

import org.springframework.cache.annotation.CacheEvict;
import org.springframework.cache.annotation.Cacheable;
import org.springframework.cache.annotation.Caching;
import org.springframework.stereotype.Service;

/** Kepware IoT Gateway: MQTT client agents, REST server agents and their IoT items. */
@Service
public class IotGatewayService {

    private static final String MQTT_CLIENT = "/project/_iot_gateway/mqtt_clients/{agent}";
    private static final String REST_SERVER = "/project/_iot_gateway/rest_servers/{agent}";
    // {agents} is "mqtt_clients" or "rest_servers"
    private static final String IOT_ITEM = "/project/_iot_gateway/{agents}/{agent}/iot_items/{item}";

    private static final String AGENT_TYPE = "iot_gateway.AGENTTYPES_TYPE";

    private final KepwareClient kepware;

    public IotGatewayService(KepwareClient kepware) {
        this.kepware = kepware;
    }

    // ---- MQTT clients ----

    @Cacheable(cacheNames = CacheConfig.IOT_AGENTS, key = "'mqtt:all'")
    public Object getMqttClients() {
        return kepware.list(MQTT_CLIENT);
    }

    @Cacheable(cacheNames = CacheConfig.IOT_AGENTS, key = "'mqtt:' + #name")
    public Object getMqttClient(String name) {
        return kepware.get(MQTT_CLIENT, name);
    }

    @CacheEvict(cacheNames = CacheConfig.IOT_AGENTS, allEntries = true)
    public Object createMqttClient(MqttClientRequest request) {
        return kepware.create(MQTT_CLIENT, toBody(request).put(AGENT_TYPE, "MQTT Client"));
    }

    @Caching(evict = {
            @CacheEvict(cacheNames = CacheConfig.IOT_AGENTS, allEntries = true),
            @CacheEvict(cacheNames = CacheConfig.IOT_ITEMS, allEntries = true)
    })
    public Object updateMqttClient(String currentName, MqttClientRequest request) {
        return kepware.update(MQTT_CLIENT, toBody(request), currentName);
    }

    @Caching(evict = {
            @CacheEvict(cacheNames = CacheConfig.IOT_AGENTS, allEntries = true),
            @CacheEvict(cacheNames = CacheConfig.IOT_ITEMS, allEntries = true)
    })
    public void deleteMqttClient(String name) {
        kepware.delete(MQTT_CLIENT, name);
    }

    // ---- REST servers ----

    @Cacheable(cacheNames = CacheConfig.IOT_AGENTS, key = "'rest:all'")
    public Object getRestServers() {
        return kepware.list(REST_SERVER);
    }

    @Cacheable(cacheNames = CacheConfig.IOT_AGENTS, key = "'rest:' + #name")
    public Object getRestServer(String name) {
        return kepware.get(REST_SERVER, name);
    }

    @CacheEvict(cacheNames = CacheConfig.IOT_AGENTS, allEntries = true)
    public Object createRestServer(RestServerRequest request) {
        return kepware.create(REST_SERVER, toBody(request).put(AGENT_TYPE, "REST Server"));
    }

    @Caching(evict = {
            @CacheEvict(cacheNames = CacheConfig.IOT_AGENTS, allEntries = true),
            @CacheEvict(cacheNames = CacheConfig.IOT_ITEMS, allEntries = true)
    })
    public Object updateRestServer(String currentName, RestServerRequest request) {
        return kepware.update(REST_SERVER, toBody(request), currentName);
    }

    @Caching(evict = {
            @CacheEvict(cacheNames = CacheConfig.IOT_AGENTS, allEntries = true),
            @CacheEvict(cacheNames = CacheConfig.IOT_ITEMS, allEntries = true)
    })
    public void deleteRestServer(String name) {
        kepware.delete(REST_SERVER, name);
    }

    // ---- IoT items (the tags an agent publishes) ----

    @Cacheable(cacheNames = CacheConfig.IOT_ITEMS, key = "'list:' + #agents + ':' + #agentName")
    public Object getIotItems(String agents, String agentName) {
        return kepware.list(IOT_ITEM, agents, agentName);
    }

    @Cacheable(cacheNames = CacheConfig.IOT_ITEMS, key = "#agents + ':' + #agentName + ':' + #itemName")
    public Object getIotItem(String agents, String agentName, String itemName) {
        return kepware.get(IOT_ITEM, agents, agentName, itemName);
    }

    @CacheEvict(cacheNames = CacheConfig.IOT_ITEMS, allEntries = true)
    public Object createIotItem(String agents, String agentName, IotItemRequest request) {
        return kepware.create(IOT_ITEM, toBody(request), agents, agentName);
    }

    @CacheEvict(cacheNames = CacheConfig.IOT_ITEMS, allEntries = true)
    public Object updateIotItem(String agents, String agentName, String currentItemName, IotItemRequest request) {
        return kepware.update(IOT_ITEM, toBody(request), agents, agentName, currentItemName);
    }

    @CacheEvict(cacheNames = CacheConfig.IOT_ITEMS, allEntries = true)
    public void deleteIotItem(String agents, String agentName, String itemName) {
        kepware.delete(IOT_ITEM, agents, agentName, itemName);
    }

    /** Kepware names an IoT item after its tag: "Channel1.Device1.Tag1" -> "Channel1_Device1_Tag1". */
    public static String iotItemName(String serverTag) {
        String name = serverTag.replace('.', '_');
        return name.startsWith("_") ? name.substring(1) : name;
    }

    // ---- request -> Kepware body (null fields are left out so Kepware keeps its defaults) ----

    private ObjectNode toBody(MqttClientRequest r) {
        ObjectNode body = kepware.newBody(r.name())
                .put("iot_gateway.MQTT_CLIENT_URL", r.url())
                .put("iot_gateway.MQTT_CLIENT_TOPIC", r.topic());
        putIfSet(body, DESCRIPTION, r.description());
        putIfSet(body, "iot_gateway.AGENTTYPES_ENABLED", r.enabled());
        putIfSet(body, "iot_gateway.MQTT_CLIENT_QOS", r.qos());
        if (r.publishMode() != null) {
            // Kepware publish type: 0 = Interval, 1 = On Data Change
            body.put("iot_gateway.AGENTTYPES_PUBLISH_TYPE", r.publishMode() == PublishMode.CYCLE ? 0 : 1);
        }
        if (r.publishFormat() != null) {
            // Kepware publish format: 0 = Narrow Format, 1 = Wide Format
            body.put("iot_gateway.AGENTTYPES_PUBLISH_FORMAT", r.publishFormat() == PublishFormat.NARROW ? 0 : 1);
        }
        putIfSet(body, "iot_gateway.AGENTTYPES_RATE_MS", r.publishRateMs());
        putIfSet(body, "iot_gateway.MQTT_CLIENT_CLIENT_ID", r.clientId());
        putIfSet(body, "iot_gateway.MQTT_CLIENT_USERNAME", r.username());
        putIfSet(body, "iot_gateway.MQTT_CLIENT_PASSWORD", r.password());
        return body;
    }

    private ObjectNode toBody(RestServerRequest r) {
        ObjectNode body = kepware.newBody(r.name());
        putIfSet(body, DESCRIPTION, r.description());
        putIfSet(body, "iot_gateway.AGENTTYPES_ENABLED", r.enabled());
        putIfSet(body, "iot_gateway.REST_SERVER_NETWORK_ADAPTER", r.networkAdapter());
        putIfSet(body, "iot_gateway.REST_SERVER_PORT_NUMBER", r.port());
        putIfSet(body, "iot_gateway.REST_SERVER_USE_HTTPS", r.useHttps());
        putIfSet(body, "iot_gateway.REST_SERVER_ENABLE_WRITE_ENDPOINT", r.enableWriteEndpoint());
        putIfSet(body, "iot_gateway.REST_SERVER_ALLOW_ANONYMOUS_LOGIN", r.allowAnonymousLogin());
        return body;
    }

    private ObjectNode toBody(IotItemRequest r) {
        ObjectNode body = kepware.newBody(iotItemName(r.serverTag()))
                .put("iot_gateway.IOT_ITEM_SERVER_TAG", r.serverTag());
        putIfSet(body, "iot_gateway.IOT_ITEM_ENABLED", r.enabled());
        if (r.publishMode() != null) {
            body.put("iot_gateway.IOT_ITEM_SEND_EVERY_SCAN", r.publishMode() == PublishMode.CYCLE);
        }
        putIfSet(body, "iot_gateway.IOT_ITEM_SCAN_RATE_MS", r.scanRateMs());
        putIfSet(body, "iot_gateway.IOT_ITEM_DEADBAND_PERCENT", r.deadbandPercent());
        return body;
    }

    private static void putIfSet(ObjectNode body, String key, Object value) {
        if (value != null) {
            body.putPOJO(key, value);
        }
    }
}
