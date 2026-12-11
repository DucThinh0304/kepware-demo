package com.fpt.kepware.service;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import com.fpt.kepware.config.UpstreamRelayProperties;
import com.fpt.kepware.entity.OnboardedDeviceEntity;
import com.fpt.kepware.entity.OnboardedMonitorEntity;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.core.ParameterizedTypeReference;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Service;
import org.springframework.web.client.RestClient;
import org.springframework.web.client.RestClientResponseException;

/**
 * HTTP REST client communicating with the standalone {@code edge-relay} service (:8081)
 * for device onboarding synchronization, gap-backfill history retrieval, and health checks.
 */
@Service
public class UpstreamRelayClient {

    private static final ParameterizedTypeReference<List<RelayHistoryRow>> HISTORY_LIST_TYPE =
            new ParameterizedTypeReference<>() {
            };
    private static final ParameterizedTypeReference<Map<String, Object>> MAP_TYPE =
            new ParameterizedTypeReference<>() {
            };

    public record RelayHistoryRow(
            Long id,
            Instant dbInsertTime,
            Instant eventTimestamp,
            String channel,
            String device,
            String publishMode,
            String payloadJson
    ) {
    }

    private final UpstreamRelayProperties props;
    private final RestClient restClient;

    @Autowired
    public UpstreamRelayClient(UpstreamRelayProperties props) {
        this(props, RestClient.builder().baseUrl(props.baseUrl()).build());
    }

    UpstreamRelayClient(UpstreamRelayProperties props, RestClient restClient) {
        this.props = props;
        this.restClient = restClient;
    }

    public boolean isEnabled() {
        return props.enabled();
    }

    public boolean shouldSyncOnboarding() {
        return props.enabled() && props.syncOnboarding();
    }

    public boolean shouldDisableIotGatewayMqtt() {
        return props.enabled() && props.disableIotGatewayMqtt();
    }

    public void upsertDevice(OnboardedDeviceEntity entity) {
        if (!shouldSyncOnboarding()) {
            return;
        }
        List<String> tags = entity.getMonitors().stream()
                .filter(OnboardedMonitorEntity::isEnabled)
                .map(OnboardedMonitorEntity::getKepwareTagName)
                .toList();

        Map<String, Object> body = new LinkedHashMap<>();
        body.put("serialNumber", entity.getSerialNumber());
        body.put("channel", entity.getKepwareChannel());
        body.put("device", entity.getKepwareDevice());
        body.put("tagGroup", entity.getKepwareTagGroup());
        body.put("publishMode", entity.getPublishMode() != null ? entity.getPublishMode().name() : "CYCLE");
        body.put("tags", tags);
        body.put("enabled", true);

        restClient.post()
                .uri("/api/relay/devices")
                .contentType(MediaType.APPLICATION_JSON)
                .body(body)
                .retrieve()
                .toBodilessEntity();
    }

    public void deleteDevice(String serialNumber) {
        if (!shouldSyncOnboarding() || serialNumber == null || serialNumber.isBlank()) {
            return;
        }
        try {
            restClient.delete()
                    .uri("/api/relay/devices/{serialNumber}", serialNumber.trim())
                    .retrieve()
                    .toBodilessEntity();
        } catch (RestClientResponseException e) {
            if (e.getStatusCode().value() == 404) {
                return;
            }
            throw e;
        }
    }

    public List<RelayHistoryRow> fetchHistory(String channel, String device, Instant start, Instant stop) {
        if (!props.enabled()) {
            return List.of();
        }
        List<RelayHistoryRow> rows = restClient.get()
                .uri(uriBuilder -> uriBuilder
                        .path("/api/relay/history")
                        .queryParam("channel", channel)
                        .queryParam("device", device)
                        .queryParam("start", start.toString())
                        .queryParam("stop", stop.toString())
                        .build())
                .retrieve()
                .body(HISTORY_LIST_TYPE);
        return rows != null ? rows : List.of();
    }

    public Map<String, Object> fetchHealth() {
        Map<String, Object> summary = new LinkedHashMap<>();
        summary.put("enabled", props.enabled());
        summary.put("baseUrl", props.baseUrl());
        if (!props.enabled()) {
            summary.put("reachable", false);
            return summary;
        }
        try {
            Map<String, Object> remote = restClient.get()
                    .uri("/api/relay/health")
                    .retrieve()
                    .body(MAP_TYPE);
            if (remote != null) {
                summary.putAll(remote);
            }
            summary.put("reachable", true);
        } catch (Exception e) {
            summary.put("reachable", false);
            summary.put("error", e.getMessage());
        }
        return summary;
    }
}
