package com.fpt.edgerelay.controller;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import com.fpt.edgerelay.dto.RelayDeviceRequest;
import com.fpt.edgerelay.dto.RelayHistoryItem;
import com.fpt.edgerelay.entity.RelayDeviceEntity;
import com.fpt.edgerelay.service.EdgeOpcUaClient;
import com.fpt.edgerelay.service.RelayCollectorService;
import com.fpt.edgerelay.service.RelayMqttPublisherService;

import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/** Standalone REST control and history backfill API exposed by Edge Relay on port 8081. */
@RestController
@RequestMapping("/api/relay")
public class RelayController {

    private final RelayCollectorService collector;
    private final RelayMqttPublisherService publisher;
    private final EdgeOpcUaClient opcUaClient;

    public RelayController(
            RelayCollectorService collector,
            RelayMqttPublisherService publisher,
            EdgeOpcUaClient opcUaClient) {
        this.collector = collector;
        this.publisher = publisher;
        this.opcUaClient = opcUaClient;
    }

    @GetMapping("/health")
    public Map<String, Object> health() {
        Map<String, Object> res = new LinkedHashMap<>(publisher.getCursorSummary());
        res.put("service", "edge-relay");
        res.put("reachable", true);
        res.put("opcuaConnected", opcUaClient.isConnected());
        res.put("registeredDevices", collector.listDevices().size());
        res.put("pollsCompleted", collector.getPollsCompleted());
        res.put("rowsPersisted", collector.getRowsPersisted());
        res.put("pollErrors", collector.getPollErrors());
        res.put("timestamp", Instant.now().toString());
        return res;
    }

    @GetMapping("/devices")
    public List<RelayDeviceEntity> listDevices() {
        return collector.listDevices();
    }

    @PostMapping("/devices")
    public RelayDeviceEntity upsertDevice(@RequestBody RelayDeviceRequest request) {
        return collector.upsertDevice(request);
    }

    @DeleteMapping("/devices/{serialNumber}")
    public ResponseEntity<Void> deleteDevice(@PathVariable String serialNumber) {
        return collector.deleteDevice(serialNumber)
                ? ResponseEntity.noContent().build()
                : ResponseEntity.notFound().build();
    }

    @GetMapping("/history")
    public List<RelayHistoryItem> history(
            @RequestParam String channel,
            @RequestParam String device,
            @RequestParam Instant start,
            @RequestParam Instant stop) {
        return collector.queryHistory(channel, device, start, stop);
    }

    @PostMapping("/poll")
    public Map<String, Object> pollNow() {
        int persisted = collector.pollOnce();
        return Map.of(
                "persistedDevices", persisted,
                "rowsPersisted", collector.getRowsPersisted(),
                "pollErrors", collector.getPollErrors());
    }

    @PostMapping("/publish")
    public Map<String, Object> publishNow() {
        int published = publisher.publishPending();
        return Map.of(
                "published", published,
                "pendingBacklog", publisher.getPendingBacklog());
    }
}
