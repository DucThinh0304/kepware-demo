package com.fpt.kepware.controller;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;

import com.fpt.kepware.config.MqttProperties;
import com.fpt.kepware.service.ExternalMqttBridgeService;
import com.fpt.kepware.service.GapDetectionBackfillService;
import com.fpt.kepware.service.InfluxDbTelemetryService;
import com.fpt.kepware.service.MqttSubscriberService;
import com.fpt.kepware.service.PipelineHealthMonitor;
import com.fpt.kepware.service.TelemetryProcessingService;
import com.fpt.kepware.service.alert.AlertEvaluationService;
import com.fpt.kepware.service.alert.AlertStorageDispatcher;
import com.fpt.kepware.service.alert.InfluxDbAlertStorageService;

import org.jspecify.annotations.Nullable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/**
 * Unified durability health, gap-check detection, and external bridge monitoring endpoints.
 */
@RestController
@RequestMapping("/api/durability")
public class DurabilityController {

    private final MqttProperties mqttProperties;
    private final MqttSubscriberService mqttSubscriber;
    private final ExternalMqttBridgeService externalMqttBridge;
    private final TelemetryProcessingService telemetryProcessor;
    private final InfluxDbTelemetryService influxDbTelemetry;
    private final AlertStorageDispatcher alertDispatcher;
    private final InfluxDbAlertStorageService influxAlertStorage;
    private final AlertEvaluationService alertEvaluation;
    private final GapDetectionBackfillService gapDetection;
    private final @Nullable PipelineHealthMonitor pipelineHealthMonitor;

    public DurabilityController(
            MqttProperties mqttProperties,
            MqttSubscriberService mqttSubscriber,
            ExternalMqttBridgeService externalMqttBridge,
            TelemetryProcessingService telemetryProcessor,
            InfluxDbTelemetryService influxDbTelemetry,
            AlertStorageDispatcher alertDispatcher,
            InfluxDbAlertStorageService influxAlertStorage,
            AlertEvaluationService alertEvaluation,
            GapDetectionBackfillService gapDetection) {
        this(mqttProperties, mqttSubscriber, externalMqttBridge, telemetryProcessor,
                influxDbTelemetry, alertDispatcher, influxAlertStorage, alertEvaluation, gapDetection, null);
    }

    @Autowired
    public DurabilityController(
            MqttProperties mqttProperties,
            MqttSubscriberService mqttSubscriber,
            ExternalMqttBridgeService externalMqttBridge,
            TelemetryProcessingService telemetryProcessor,
            InfluxDbTelemetryService influxDbTelemetry,
            AlertStorageDispatcher alertDispatcher,
            InfluxDbAlertStorageService influxAlertStorage,
            AlertEvaluationService alertEvaluation,
            GapDetectionBackfillService gapDetection,
            @Nullable PipelineHealthMonitor pipelineHealthMonitor) {
        this.mqttProperties = mqttProperties;
        this.mqttSubscriber = mqttSubscriber;
        this.externalMqttBridge = externalMqttBridge;
        this.telemetryProcessor = telemetryProcessor;
        this.influxDbTelemetry = influxDbTelemetry;
        this.alertDispatcher = alertDispatcher;
        this.influxAlertStorage = influxAlertStorage;
        this.alertEvaluation = alertEvaluation;
        this.gapDetection = gapDetection;
        this.pipelineHealthMonitor = pipelineHealthMonitor;
    }

    @GetMapping("/health")
    public Map<String, Object> health() {
        Map<String, Object> localMqtt = new LinkedHashMap<>();
        localMqtt.put("enabled", mqttProperties.enabled());
        localMqtt.put("connected", mqttSubscriber.isConnected());
        localMqtt.put("brokerUrl", mqttProperties.brokerUrl());
        localMqtt.put("subscriptions", mqttSubscriber.getSubscriptions());

        Map<String, Object> externalMqtt = new LinkedHashMap<>();
        externalMqtt.put("enabled", externalMqttBridge.isEnabled());
        externalMqtt.put("connected", externalMqttBridge.isConnected());
        externalMqtt.put("brokerUrl", externalMqttBridge.getBrokerUrl());
        externalMqtt.put("outboundPending", externalMqttBridge.getOutboundPendingCount());
        externalMqtt.put("publishedCount", externalMqttBridge.getPublishedCount());
        externalMqtt.put("publishFailures", externalMqttBridge.getPublishFailures());
        externalMqtt.put("commandsProcessed", externalMqttBridge.getCommandsProcessed());
        externalMqtt.put("duplicateCommandsSkipped", externalMqttBridge.getDuplicateCommandsSkipped());

        Map<String, Object> telemetry = new LinkedHashMap<>();
        telemetry.put("influxDbEnabled", influxDbTelemetry.isEnabled());
        telemetry.put("messagesReceived", telemetryProcessor.getMessagesReceived());
        telemetry.put("skippedIncomplete", telemetryProcessor.getSkippedIncomplete());
        telemetry.put("rawDeadLettered", telemetryProcessor.getRawDeadLettered());
        telemetry.put("syncLagMs", telemetryProcessor.getSyncLagMs());
        telemetry.put("cycleWrites", influxDbTelemetry.getCycleWrites());
        telemetry.put("onChangeWrites", influxDbTelemetry.getOnChangeWrites());
        telemetry.put("failedWrites", influxDbTelemetry.getFailedWrites());
        telemetry.put("deadLetteredWrites", influxDbTelemetry.getDeadLetteredWrites());
        telemetry.put("queuedMessages", influxDbTelemetry.getQueuedMessages());

        Map<String, Object> alerts = new LinkedHashMap<>();
        alerts.put("postgresWrites", alertDispatcher.getPostgresWrites());
        alerts.put("postgresFailures", alertDispatcher.getPostgresFailures());
        alerts.put("postgresOutboxPending", alertDispatcher.getOutboxPendingCount());
        alerts.put("influxWrites", alertDispatcher.getInfluxWrites());
        alerts.put("influxFailures", alertDispatcher.getInfluxFailures());
        alerts.put("influxDeadLetteredWrites", influxAlertStorage.getDeadLetteredWrites());
        alerts.put("influxQueuedAlerts", influxAlertStorage.getQueuedAlerts());
        alerts.put("skippedStaleEvaluations", alertEvaluation.getSkippedStaleEvaluations());

        Map<String, Object> result = new LinkedHashMap<>();
        result.put("timestamp", Instant.now().toString());
        result.put("localMqtt", localMqtt);
        result.put("externalMqtt", externalMqtt);
        result.put("telemetry", telemetry);
        result.put("alerts", alerts);
        result.put("gapDetection", gapDetection.getMetrics());
        if (pipelineHealthMonitor != null) {
            result.put("pipeline", pipelineHealthMonitor.getStatus());
        }
        return result;
    }

    @PostMapping("/gap-check")
    public Map<String, Object> runGapCheck(
            @RequestParam(defaultValue = "15") int lookbackMinutes) {
        return gapDetection.runGapCheck(lookbackMinutes);
    }

    @PostMapping("/external/publish-test")
    public Map<String, Object> publishExternalTest(@RequestBody(required = false) Map<String, Object> body) {
        Map<String, Object> payload = new LinkedHashMap<>();
        if (body != null) {
            payload.putAll(body);
        }
        payload.putIfAbsent("eventType", "TEST_STATUS");
        payload.putIfAbsent("message", "Local showcase external MQTT bridge test");
        payload.put("timestamp", Instant.now().toString());

        externalMqttBridge.enqueueOutbound(null, payload);
        int sentNow = externalMqttBridge.flushOutboundQueue();
        Map<String, Object> res = new LinkedHashMap<>();
        res.put("queued", true);
        res.put("sentNow", sentNow);
        res.put("outboundPending", externalMqttBridge.getOutboundPendingCount());
        return res;
    }
}
