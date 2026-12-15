package com.fpt.kepware.service;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executor;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fpt.kepware.config.ExternalMqttProperties;
import com.fpt.kepware.dto.OpcUaTagWriteResponse;
import com.fpt.kepware.dto.alert.AlertRule;
import com.fpt.kepware.entity.ExternalMqttOutboxEntity;
import com.fpt.kepware.repository.ExternalMqttOutboxRepository;

import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;

import org.eclipse.paho.client.mqttv3.IMqttClient;
import org.eclipse.paho.client.mqttv3.IMqttDeliveryToken;
import org.eclipse.paho.client.mqttv3.MqttCallbackExtended;
import org.eclipse.paho.client.mqttv3.MqttClient;
import org.eclipse.paho.client.mqttv3.MqttConnectOptions;
import org.eclipse.paho.client.mqttv3.MqttException;
import org.eclipse.paho.client.mqttv3.MqttMessage;
import org.eclipse.paho.client.mqttv3.MqttTopic;
import org.eclipse.paho.client.mqttv3.persist.MemoryPersistence;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.domain.PageRequest;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

/**
 * Isolated External Mosquitto Pub/Sub bridge (Option A: outbound alerts/acks + inbound idempotent
 * commands). Uses its own persisted outbox queue and Paho client so WAN/firewall outages never block
 * local telemetry ingestion.
 */
@Service
public class ExternalMqttBridgeService implements MqttCallbackExtended {

    private static final Logger log = LoggerFactory.getLogger(ExternalMqttBridgeService.class);
    private static final String STATUS_PENDING = "PENDING";
    private static final String STATUS_SENT = "SENT";
    private static final int MAX_DEDUP_IDS = 10_000;

    private record SpooledOutbound(String topic, String payloadJson, Instant createdAt) {
    }

    private final ExternalMqttProperties props;
    private final ExternalMqttOutboxRepository outboxRepository;
    private final ObjectMapper objectMapper;
    private final @Nullable OpcUaClientService opcUaClientService;
    private final Path diskSpoolPath;

    private final ScheduledExecutorService connector = Executors.newSingleThreadScheduledExecutor(r -> {
        Thread t = new Thread(r, "external-mqtt-connector");
        t.setDaemon(true);
        return t;
    });
    private final Executor subscribeExecutor;

    private final Map<String, Boolean> processedCommandIds = new LinkedHashMap<>(256, 0.75f, false) {
        @Override
        protected boolean removeEldestEntry(Map.Entry<String, Boolean> eldest) {
            return size() > MAX_DEDUP_IDS;
        }
    };

    private volatile IMqttClient client;
    private volatile boolean shuttingDown;

    private final AtomicLong publishedCount = new AtomicLong();
    private final AtomicLong publishFailures = new AtomicLong();
    private final AtomicLong commandsProcessed = new AtomicLong();
    private final AtomicLong duplicateCommandsSkipped = new AtomicLong();

    @Autowired
    public ExternalMqttBridgeService(
            ExternalMqttProperties props,
            ExternalMqttOutboxRepository outboxRepository,
            ObjectMapper objectMapper,
            @Nullable OpcUaClientService opcUaClientService) {
        this(props, outboxRepository, objectMapper, opcUaClientService, null, null);
    }

    ExternalMqttBridgeService(
            ExternalMqttProperties props,
            ExternalMqttOutboxRepository outboxRepository,
            ObjectMapper objectMapper,
            @Nullable OpcUaClientService opcUaClientService,
            IMqttClient client,
            Executor subscribeExecutor) {
        this.props = props;
        this.outboxRepository = outboxRepository;
        this.objectMapper = objectMapper;
        this.opcUaClientService = opcUaClientService;
        this.diskSpoolPath = Path.of(props.diskSpoolFile());
        this.client = client;
        this.subscribeExecutor = subscribeExecutor != null ? subscribeExecutor : this.connector;
    }

    @PostConstruct
    public void start() {
        if (!props.enabled()) {
            log.info("External MQTT bridge is disabled (mqtt.external.enabled=false)");
            return;
        }
        connector.execute(this::connectWithRetry);
    }

    private void connectWithRetry() {
        if (shuttingDown) {
            return;
        }
        try {
            if (client == null) {
                client = new MqttClient(props.brokerUrl(), props.clientId(), new MemoryPersistence());
                client.setCallback(this);
                client.setManualAcks(true);
            }
            if (client.isConnected()) {
                return;
            }
            MqttConnectOptions options = new MqttConnectOptions();
            options.setAutomaticReconnect(true);
            options.setCleanSession(false);
            options.setConnectionTimeout(10);
            options.setKeepAliveInterval(30);
            if (props.username() != null && !props.username().isBlank()) {
                options.setUserName(props.username());
                options.setPassword(props.password() == null ? new char[0] : props.password().toCharArray());
            }
            log.info("Connecting External MQTT bridge to {} as {}", props.brokerUrl(), props.clientId());
            client.connect(options);
        } catch (MqttException e) {
            log.warn("External MQTT bridge failed to connect to {} ({}); retrying in {} ms",
                    props.brokerUrl(), e.getMessage(), props.reconnectDelayMs());
            connector.schedule(this::connectWithRetry, props.reconnectDelayMs(), TimeUnit.MILLISECONDS);
        }
    }

    @Override
    public void connectComplete(boolean reconnect, String serverURI) {
        log.info("External MQTT bridge {} to {}", reconnect ? "reconnected" : "connected", serverURI);
        if (!shuttingDown) {
            subscribeExecutor.execute(this::subscribeCommands);
        }
    }

    private void subscribeCommands() {
        IMqttClient activeClient = this.client;
        if (shuttingDown || activeClient == null || !activeClient.isConnected()) {
            return;
        }
        try {
            activeClient.subscribe(props.commandSubscribeTopic(), props.qos());
            log.info("External MQTT bridge subscribed to '{}'", props.commandSubscribeTopic());
        } catch (MqttException e) {
            log.error("External MQTT bridge failed to subscribe to '{}': {}",
                    props.commandSubscribeTopic(), e.getMessage());
        }
    }

    public void publishAlertEvent(
            String eventType,
            AlertRule rule,
            String publishMode,
            String message,
            Instant timestamp) {
        publishAlertEvent(eventType, rule, publishMode, message, timestamp, false);
    }

    public void publishAlertEvent(
            String eventType,
            AlertRule rule,
            String publishMode,
            String message,
            Instant timestamp,
            boolean late) {
        if (!props.enabled() || rule == null) {
            return;
        }
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("eventType", eventType);
        body.put("ruleId", rule.id());
        body.put("ruleName", rule.name());
        body.put("channel", rule.channelName());
        body.put("device", rule.assetName());
        body.put("severity", rule.severity() != null ? rule.severity().name() : null);
        body.put("publishMode", publishMode);
        body.put("message", message);
        body.put("timestamp", (timestamp != null ? timestamp : Instant.now()).toString());
        body.put("late", late);
        enqueueOutbound(props.alertPublishTopic(), body);
    }

    public void enqueueOutbound(String topic, Map<String, Object> payload) {
        String resolvedTopic = (topic == null || topic.isBlank()) ? props.alertPublishTopic() : topic.trim();
        String json;
        try {
            json = objectMapper.writeValueAsString(payload);
        } catch (Exception e) {
            throw new IllegalArgumentException("Failed to serialize external MQTT payload", e);
        }
        Instant now = Instant.now();
        try {
            ExternalMqttOutboxEntity entity = new ExternalMqttOutboxEntity();
            entity.setTopic(resolvedTopic);
            entity.setPayloadJson(json);
            entity.setStatus(STATUS_PENDING);
            entity.setAttempts(0);
            entity.setCreatedAt(now);
            outboxRepository.save(entity);
        } catch (Exception dbFailure) {
            log.warn("PostgreSQL unreachable while enqueueing external MQTT message; spooling to disk: {}",
                    dbFailure.getMessage());
            appendDiskSpool(new SpooledOutbound(resolvedTopic, json, now));
        }
    }

    @Scheduled(fixedDelayString = "${mqtt.external.flush-interval-ms:1000}")
    public void scheduledFlush() {
        if (!props.enabled()) {
            return;
        }
        flushOutboundQueue();
    }

    public synchronized int flushOutboundQueue() {
        drainDiskSpoolToDatabase();
        IMqttClient activeClient = this.client;
        if (activeClient == null || !activeClient.isConnected()) {
            return 0;
        }

        List<ExternalMqttOutboxEntity> pending = outboxRepository.findByStatusOrderByIdAsc(
                STATUS_PENDING, PageRequest.of(0, 100));
        if (pending.isEmpty()) {
            return 0;
        }

        int sent = 0;
        for (ExternalMqttOutboxEntity row : pending) {
            try {
                activeClient.publish(
                        row.getTopic(),
                        row.getPayloadJson().getBytes(StandardCharsets.UTF_8),
                        props.qos(),
                        false);
                row.setStatus(STATUS_SENT);
                row.setSentAt(Instant.now());
                outboxRepository.save(row);
                sent++;
                publishedCount.incrementAndGet();
            } catch (Exception e) {
                publishFailures.incrementAndGet();
                row.setAttempts(row.getAttempts() + 1);
                row.setLastError(e.getMessage());
                outboxRepository.save(row);
                log.warn("External MQTT publish failed for outbox id={}: {}", row.getId(), e.getMessage());
                return sent;
            }
        }
        return sent;
    }

    @Override
    public void messageArrived(String topic, MqttMessage message) {
        try {
            if (!MqttTopic.isMatched(props.commandSubscribeTopic(), topic)) {
                ack(message);
                return;
            }
            String raw = new String(message.getPayload(), StandardCharsets.UTF_8);
            handleInboundCommand(raw);
        } catch (Exception e) {
            log.error("Failed handling inbound external MQTT command on '{}': {}", topic, e.getMessage());
        } finally {
            ack(message);
        }
    }

    void handleInboundCommand(String rawJson) {
        JsonNode root;
        try {
            root = objectMapper.readTree(rawJson);
        } catch (Exception e) {
            log.warn("Ignoring invalid JSON command from External Mosquitto: {}", e.getMessage());
            return;
        }
        String commandId = root.path("commandId").asText(null);
        String action = root.path("action").asText("").trim().toUpperCase();
        if (commandId == null || commandId.isBlank() || action.isEmpty()) {
            log.warn("Ignoring external MQTT command missing commandId or action: {}", rawJson);
            return;
        }

        synchronized (processedCommandIds) {
            if (processedCommandIds.containsKey(commandId)) {
                duplicateCommandsSkipped.incrementAndGet();
                log.info("Skipping duplicate external MQTT commandId={}", commandId);
                return;
            }
            processedCommandIds.put(commandId, Boolean.TRUE);
        }

        Map<String, Object> ackPayload = new LinkedHashMap<>();
        ackPayload.put("commandId", commandId);
        ackPayload.put("action", action);
        ackPayload.put("timestamp", Instant.now().toString());

        try {
            if ("PING".equals(action)) {
                ackPayload.put("status", "OK");
                ackPayload.put("message", "PONG");
            } else if ("OPCUA_WRITE".equals(action)) {
                if (opcUaClientService == null) {
                    throw new IllegalStateException("OPC-UA client service unavailable");
                }
                String nodeId = textOrNull(root, "nodeId");
                String channel = textOrNull(root, "channel");
                String device = textOrNull(root, "device");
                String tag = textOrNull(root, "tag");
                String dataType = textOrNull(root, "dataType");
                Object value = objectMapper.treeToValue(root.get("value"), Object.class);
                OpcUaTagWriteResponse write = opcUaClientService.writeTag(nodeId, channel, device, tag, value, dataType);
                ackPayload.put("status", write.good() ? "OK" : "BAD");
                ackPayload.put("nodeId", write.nodeId());
                ackPayload.put("writtenValue", write.writtenValue());
                ackPayload.put("opcStatus", write.status());
            } else {
                ackPayload.put("status", "UNSUPPORTED");
                ackPayload.put("message", "Unsupported action: " + action);
            }
            commandsProcessed.incrementAndGet();
        } catch (Exception e) {
            ackPayload.put("status", "ERROR");
            ackPayload.put("message", e.getMessage());
        }

        enqueueOutbound(props.commandAckTopic(), ackPayload);
    }

    private static String textOrNull(JsonNode root, String field) {
        String text = root.path(field).asText(null);
        return (text == null || text.isBlank()) ? null : text.trim();
    }

    private void ack(MqttMessage message) {
        IMqttClient activeClient = this.client;
        if (message.getQos() == 0 || activeClient == null) {
            return;
        }
        try {
            activeClient.messageArrivedComplete(message.getId(), message.getQos());
        } catch (Exception e) {
            log.warn("Could not ack external MQTT message id={}: {}", message.getId(), e.getMessage());
        }
    }

    private synchronized void appendDiskSpool(SpooledOutbound item) {
        try {
            Path parent = diskSpoolPath.toAbsolutePath().getParent();
            if (parent != null) {
                Files.createDirectories(parent);
            }
            String line = objectMapper.writeValueAsString(item) + System.lineSeparator();
            Files.writeString(diskSpoolPath, line, StandardCharsets.UTF_8,
                    StandardOpenOption.CREATE, StandardOpenOption.APPEND);
        } catch (IOException e) {
            log.error("Failed to write external MQTT disk spool {}: {}", diskSpoolPath, e.getMessage());
        }
    }

    private synchronized void drainDiskSpoolToDatabase() {
        if (!Files.exists(diskSpoolPath)) {
            return;
        }
        List<String> lines;
        try {
            lines = Files.readAllLines(diskSpoolPath, StandardCharsets.UTF_8);
        } catch (IOException e) {
            return;
        }
        if (lines.isEmpty()) {
            deleteQuietly(diskSpoolPath);
            return;
        }
        List<String> remaining = new ArrayList<>();
        boolean dbDown = false;
        for (String line : lines) {
            if (line == null || line.isBlank()) {
                continue;
            }
            if (dbDown) {
                remaining.add(line);
                continue;
            }
            try {
                SpooledOutbound item = objectMapper.readValue(line, SpooledOutbound.class);
                ExternalMqttOutboxEntity entity = new ExternalMqttOutboxEntity();
                entity.setTopic(item.topic());
                entity.setPayloadJson(item.payloadJson());
                entity.setStatus(STATUS_PENDING);
                entity.setAttempts(0);
                entity.setCreatedAt(item.createdAt() != null ? item.createdAt() : Instant.now());
                outboxRepository.save(entity);
            } catch (Exception e) {
                dbDown = true;
                remaining.add(line);
            }
        }
        try {
            if (remaining.isEmpty()) {
                Files.deleteIfExists(diskSpoolPath);
            } else {
                Path tmp = diskSpoolPath.resolveSibling(diskSpoolPath.getFileName() + ".tmp");
                Files.write(tmp, remaining, StandardCharsets.UTF_8,
                        StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING);
                Files.move(tmp, diskSpoolPath, StandardCopyOption.REPLACE_EXISTING);
            }
        } catch (IOException ignored) {
            // Best effort update
        }
    }

    private static void deleteQuietly(Path file) {
        try {
            Files.deleteIfExists(file);
        } catch (IOException ignored) {
            // ignored
        }
    }

    @Override
    public void connectionLost(Throwable cause) {
        log.warn("External MQTT bridge connection lost: {}", cause == null ? "unknown" : cause.getMessage());
    }

    @Override
    public void deliveryComplete(IMqttDeliveryToken token) {
        // Synchronous publish() waits for PUBACK
    }

    public boolean isEnabled() {
        return props.enabled();
    }

    public boolean isConnected() {
        return client != null && client.isConnected();
    }

    public String getBrokerUrl() {
        return props.brokerUrl();
    }

    public long getOutboundPendingCount() {
        long dbCount = 0L;
        try {
            dbCount = outboxRepository.countByStatus(STATUS_PENDING);
        } catch (Exception ignored) {
            // DB unavailable
        }
        long diskCount = 0L;
        if (Files.exists(diskSpoolPath)) {
            try {
                diskCount = Files.readAllLines(diskSpoolPath, StandardCharsets.UTF_8).stream()
                        .filter(l -> l != null && !l.isBlank())
                        .count();
            } catch (IOException ignored) {
                // ignore
            }
        }
        return dbCount + diskCount;
    }

    public long getPublishedCount() {
        return publishedCount.get();
    }

    public long getPublishFailures() {
        return publishFailures.get();
    }

    public long getCommandsProcessed() {
        return commandsProcessed.get();
    }

    public long getDuplicateCommandsSkipped() {
        return duplicateCommandsSkipped.get();
    }

    @PreDestroy
    public void stop() {
        shuttingDown = true;
        connector.shutdownNow();
        if (client != null) {
            try {
                if (client.isConnected()) {
                    client.disconnectForcibly(2000);
                }
                client.close();
            } catch (MqttException e) {
                log.debug("Error closing external MQTT client: {}", e.getMessage());
            }
        }
    }
}
