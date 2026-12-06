package com.fpt.kepware.service;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

import com.fpt.kepware.config.OnboardingProperties;
import com.fpt.kepware.dto.GatewayProvisionRequest;
import com.fpt.kepware.dto.GatewayProvisionResult;
import com.fpt.kepware.dto.IotItemRequest;
import com.fpt.kepware.dto.MqttClientRequest;
import com.fpt.kepware.dto.PublishFormat;
import com.fpt.kepware.dto.PublishMode;
import com.fpt.kepware.repository.OnboardedDeviceRepository;

import org.springframework.stereotype.Service;
import org.springframework.web.client.RestClientResponseException;

/**
 * Creates an IoT Gateway MQTT client that publishes a chosen set of existing tags or whole devices.
 * The agent always publishes to the topic this app ingests for its publish mode, so the data is stored.
 */
@Service
public class GatewayProvisioningService {

    private static final String MQTT_CLIENTS = "mqtt_clients";
    private static final String DEVICE = "/project/channels/{channel}/devices/{device}";

    private final IotGatewayService iotGateway;
    private final KepwareClient kepware;
    private final OnboardedDeviceRepository devices;
    private final OnboardingProperties props;

    public GatewayProvisioningService(
            IotGatewayService iotGateway,
            KepwareClient kepware,
            OnboardedDeviceRepository devices,
            OnboardingProperties props) {
        this.iotGateway = iotGateway;
        this.kepware = kepware;
        this.devices = devices;
        this.props = props;
    }

    public GatewayProvisionResult provision(GatewayProvisionRequest request, boolean dryRun) {
        PublishMode mode = request.resolvedPublishMode();
        String topic = mode == PublishMode.ON_CHANGE ? props.onChangeTopic() : props.cycleTopic();
        String agent = request.name().trim();

        Set<String> serverTags = new LinkedHashSet<>();
        Map<String, String> errors = new LinkedHashMap<>();
        if (request.devices() != null) {
            for (String ref : request.devices()) {
                try {
                    String[] channelDevice = resolveDevice(ref);
                    List<String> found = new ArrayList<>();
                    collectTags(DEVICE, new ArrayList<>(List.of(channelDevice[0], channelDevice[1])),
                            channelDevice[0] + "." + channelDevice[1], found);
                    if (found.isEmpty()) {
                        errors.put(ref, "device has no tags");
                    }
                    serverTags.addAll(found);
                } catch (RestClientResponseException e) {
                    errors.put(ref, e.getStatusCode().value() == 404 ? "device not found in Kepware" : e.getMessage());
                } catch (IllegalArgumentException e) {
                    errors.put(ref, e.getMessage());
                }
            }
        }
        if (request.tags() != null) {
            for (String tag : request.tags()) {
                if (tag == null || tag.trim().split("\\.").length < 3) {
                    errors.put(String.valueOf(tag), "tag must be a full path: Channel.Device[.Group].Tag");
                } else {
                    serverTags.add(tag.trim());
                }
            }
        }

        boolean agentExists = exists(() -> iotGateway.getMqttClient(agent));
        Set<String> existingNames = agentExists ? itemNames(iotGateway.getIotItems(MQTT_CLIENTS, agent)) : Set.of();

        List<String> created = new ArrayList<>();
        List<String> existing = new ArrayList<>();
        if (!agentExists && !dryRun) {
            iotGateway.createMqttClient(new MqttClientRequest(
                    agent,
                    request.description() != null ? request.description() : "Gateway for selected tags (" + mode + ")",
                    true,
                    props.kepwareMqttBrokerUrl(),
                    topic,
                    1,
                    mode,
                    // same formats the ingest path expects per topic (see DeviceOnboardingService.ensureMqttAgent)
                    mode == PublishMode.ON_CHANGE ? PublishFormat.NARROW : PublishFormat.WIDE,
                    request.publishRateMs() != null ? request.publishRateMs() : props.defaultPublishRateMs(),
                    null, null, null));
        }
        for (String serverTag : serverTags) {
            if (existingNames.contains(IotGatewayService.iotItemName(serverTag))) {
                existing.add(serverTag);
                continue;
            }
            if (dryRun) {
                created.add(serverTag);
                continue;
            }
            try {
                iotGateway.createIotItem(MQTT_CLIENTS, agent, new IotItemRequest(serverTag, true, mode, null, null));
                created.add(serverTag);
            } catch (RestClientResponseException e) {
                if (isAlreadyExists(e)) {
                    existing.add(serverTag);
                } else {
                    errors.put(serverTag, e.getStatusCode().value() + " " + e.getResponseBodyAsString());
                }
            }
        }
        return new GatewayProvisionResult(agent, topic, mode, dryRun, !agentExists, created, existing, errors);
    }

    /** Serial number of an onboarded device, else "Channel.Device" (Kepware names cannot contain '.'). */
    String[] resolveDevice(String ref) {
        if (ref == null || ref.isBlank()) {
            throw new IllegalArgumentException("device reference must not be blank");
        }
        String trimmed = ref.trim();
        var onboarded = devices.findBySerialNumberIgnoreCase(trimmed);
        if (onboarded.isPresent()) {
            return new String[] {onboarded.get().getKepwareChannel(), onboarded.get().getKepwareDevice()};
        }
        String[] parts = trimmed.split("\\.");
        if (parts.length != 2) {
            throw new IllegalArgumentException("unknown serial number; use an onboarded serial or Channel.Device");
        }
        return parts;
    }

    /** Walks the device's tags and nested tag groups, adding each as a full "Channel.Device.Group.Tag" path. */
    private void collectTags(String uri, List<Object> vars, String path, List<String> out) {
        for (String tag : names(kepware.get(uri + "/tags", vars.toArray()))) {
            out.add(path + "." + tag);
        }
        String groupUri = uri + "/tag_groups/{g" + vars.size() + "}";
        for (String group : names(kepware.get(uri + "/tag_groups", vars.toArray()))) {
            List<Object> childVars = new ArrayList<>(vars);
            childVars.add(group);
            collectTags(groupUri, childVars, path + "." + group, out);
        }
    }

    private static List<String> names(Object kepwareList) {
        List<String> names = new ArrayList<>();
        if (kepwareList instanceof List<?> list) {
            for (Object item : list) {
                if (item instanceof Map<?, ?> map && map.get(KepwareClient.NAME) != null) {
                    names.add(map.get(KepwareClient.NAME).toString());
                }
            }
        }
        return names;
    }

    private static Set<String> itemNames(Object kepwareList) {
        return new LinkedHashSet<>(names(kepwareList));
    }

    private static boolean exists(Runnable getter) {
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

    private static boolean isAlreadyExists(RestClientResponseException e) {
        int status = e.getStatusCode().value();
        String body = e.getResponseBodyAsString().toLowerCase(Locale.ROOT);
        return status == 409 || (status == 400 && (body.contains("already exists") || body.contains("not unique")));
    }
}
