package com.fpt.edgerelay.service;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.fpt.edgerelay.config.EdgeRelayProperties;
import com.fpt.edgerelay.entity.RelayCursorEntity;
import com.fpt.edgerelay.entity.RelayTelemetryEntity;
import com.fpt.edgerelay.repository.RelayCursorRepository;
import com.fpt.edgerelay.repository.RelayTelemetryRepository;

import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;

import org.eclipse.paho.client.mqttv3.IMqttClient;
import org.eclipse.paho.client.mqttv3.IMqttDeliveryToken;
import org.eclipse.paho.client.mqttv3.MqttCallbackExtended;
import org.eclipse.paho.client.mqttv3.MqttClient;
import org.eclipse.paho.client.mqttv3.MqttConnectOptions;
import org.eclipse.paho.client.mqttv3.MqttException;
import org.eclipse.paho.client.mqttv3.MqttMessage;
import org.eclipse.paho.client.mqttv3.persist.MemoryPersistence;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.domain.PageRequest;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

/**
 * Publishes staged {@code relay_telemetry_outbox} rows to Local Mosquitto at QoS 1 using a
 * persisted DB insert-time + ID cursor, rewinding {@code overlapSeconds} (default 25s) on
 * reconnect to cover Mosquitto's 5s autosave crash window.
 */
@Service
public class RelayMqttPublisherService implements MqttCallbackExtended {

    private static final Logger log = LoggerFactory.getLogger(RelayMqttPublisherService.class);

    private final EdgeRelayProperties props;
    private final RelayTelemetryRepository telemetryRepository;
    private final RelayCursorRepository cursorRepository;
    private final ObjectMapper objectMapper;

    private final ScheduledExecutorService connector = Executors.newSingleThreadScheduledExecutor(r -> {
        Thread t = new Thread(r, "edge-relay-mqtt-connector");
        t.setDaemon(true);
        return t;
    });

    private volatile IMqttClient client;
    private volatile boolean shuttingDown;
    private final AtomicBoolean needsOverlapReplay = new AtomicBoolean(true);
    private final AtomicLong publishedMessages = new AtomicLong();
    private final AtomicLong overlapReplays = new AtomicLong();
    private final AtomicLong publishFailures = new AtomicLong();

    @Autowired
    public RelayMqttPublisherService(
            EdgeRelayProperties props,
            RelayTelemetryRepository telemetryRepository,
            RelayCursorRepository cursorRepository,
            ObjectMapper objectMapper) {
        this(props, telemetryRepository, cursorRepository, objectMapper, null);
    }

    public RelayMqttPublisherService(
            EdgeRelayProperties props,
            RelayTelemetryRepository telemetryRepository,
            RelayCursorRepository cursorRepository,
            ObjectMapper objectMapper,
            IMqttClient client) {
        this.props = props;
        this.telemetryRepository = telemetryRepository;
        this.cursorRepository = cursorRepository;
        this.objectMapper = objectMapper;
        this.client = client;
    }

    @PostConstruct
    public void start() {
        if (!props.mqttEnabled()) {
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
                client = new MqttClient(props.mqttBrokerUrl(), props.mqttClientId(), new MemoryPersistence());
                client.setCallback(this);
            }
            if (client.isConnected()) {
                return;
            }
            MqttConnectOptions options = new MqttConnectOptions();
            options.setAutomaticReconnect(true);
            options.setCleanSession(false);
            options.setConnectionTimeout(10);
            options.setKeepAliveInterval(30);
            if (props.mqttUsername() != null && !props.mqttUsername().isBlank()) {
                options.setUserName(props.mqttUsername());
                options.setPassword(props.mqttPassword() == null ? new char[0] : props.mqttPassword().toCharArray());
            }
            log.info("Edge Relay connecting MQTT publisher to {} as {}", props.mqttBrokerUrl(), props.mqttClientId());
            client.connect(options);
        } catch (MqttException e) {
            log.warn("Edge Relay MQTT publisher could not connect to {} ({}); retrying in 5s",
                    props.mqttBrokerUrl(), e.getMessage());
            connector.schedule(this::connectWithRetry, 5000, TimeUnit.MILLISECONDS);
        }
    }

    @Scheduled(fixedDelayString = "${edge-relay.publish-interval-ms:500}")
    public void scheduledPublish() {
        if (!props.mqttEnabled()) {
            return;
        }
        publishPending();
    }

    public synchronized int publishPending() {
        IMqttClient activeClient = this.client;
        if (activeClient == null || !activeClient.isConnected()) {
            needsOverlapReplay.set(true);
            return 0;
        }

        RelayCursorEntity cursor = loadOrCreateCursor();
        boolean overlapMode = needsOverlapReplay.get()
                && props.overlapSeconds() > 0
                && cursor.getLastPubTime() != null
                && cursor.getLastPubTime().isAfter(Instant.EPOCH);

        PageRequest page = PageRequest.of(0, props.batchSize());
        List<RelayTelemetryEntity> rows;
        if (overlapMode) {
            Instant rewindFrom = cursor.getLastPubTime().minusSeconds(props.overlapSeconds());
            rows = telemetryRepository.findByDbInsertTimeGreaterThanEqualOrderByIdAsc(rewindFrom, page);
            if (!rows.isEmpty()) {
                overlapReplays.incrementAndGet();
                log.info("Edge Relay reconnecting with {}s overlap from {}: replaying/draining {} row(s)",
                        props.overlapSeconds(), rewindFrom, rows.size());
            }
        } else {
            rows = telemetryRepository.findByIdGreaterThanOrderByIdAsc(cursor.getLastPubId(), page);
        }

        if (rows.isEmpty()) {
            needsOverlapReplay.set(false);
            return 0;
        }

        int published = 0;
        for (RelayTelemetryEntity row : rows) {
            boolean isOverlapRow = row.getId() <= cursor.getLastPubId();
            String topic = "ON_CHANGE".equalsIgnoreCase(row.getPublishMode())
                    ? props.onChangeTopic()
                    : props.cycleTopic();
            String payload = isOverlapRow ? withReplayFlag(row.getPayloadJson()) : row.getPayloadJson();

            try {
                activeClient.publish(topic, payload.getBytes(StandardCharsets.UTF_8), props.mqttQos(), false);
                long nextId = Math.max(cursor.getLastPubId(), row.getId());
                Instant nextTime = cursor.getLastPubTime().isAfter(row.getDbInsertTime())
                        ? cursor.getLastPubTime()
                        : row.getDbInsertTime();
                cursor.setLastPubId(nextId);
                cursor.setLastPubTime(nextTime);
                cursor.setUpdatedAt(Instant.now());
                cursorRepository.save(cursor);
                published++;
                publishedMessages.incrementAndGet();
            } catch (Exception e) {
                publishFailures.incrementAndGet();
                needsOverlapReplay.set(true);
                log.warn("Edge Relay MQTT publish failed for row id={}: {}", row.getId(), e.getMessage());
                return published;
            }
        }

        needsOverlapReplay.set(false);
        return published;
    }

    private RelayCursorEntity loadOrCreateCursor() {
        return cursorRepository.findById(props.cursorName()).orElseGet(() -> {
            RelayCursorEntity created = new RelayCursorEntity();
            created.setCursorName(props.cursorName());
            created.setLastPubId(0L);
            created.setLastPubTime(Instant.EPOCH);
            created.setUpdatedAt(Instant.now());
            return cursorRepository.save(created);
        });
    }

    private String withReplayFlag(String payloadJson) {
        try {
            JsonNode tree = objectMapper.readTree(payloadJson);
            if (tree instanceof ObjectNode obj) {
                obj.put("replay", true);
                return objectMapper.writeValueAsString(obj);
            }
        } catch (Exception ignored) {
            // Fall back to original payload
        }
        return payloadJson;
    }

    @Override
    public void connectComplete(boolean reconnect, String serverURI) {
        log.info("Edge Relay MQTT publisher {} to {}", reconnect ? "reconnected" : "connected", serverURI);
        if (reconnect) {
            needsOverlapReplay.set(true);
        }
    }

    @Override
    public void connectionLost(Throwable cause) {
        needsOverlapReplay.set(true);
        log.warn("Edge Relay MQTT publisher connection lost: {}", cause == null ? "unknown" : cause.getMessage());
    }

    @Override
    public void messageArrived(String topic, MqttMessage message) {
        // Publisher only
    }

    @Override
    public void deliveryComplete(IMqttDeliveryToken token) {
        // Synchronous publish() awaits PUBACK
    }

    public boolean isConnected() {
        return client != null && client.isConnected();
    }

    public long getPublishedMessages() {
        return publishedMessages.get();
    }

    public long getOverlapReplays() {
        return overlapReplays.get();
    }

    public long getPublishFailures() {
        return publishFailures.get();
    }

    public long getPendingBacklog() {
        try {
            long lastId = cursorRepository.findById(props.cursorName())
                    .map(RelayCursorEntity::getLastPubId)
                    .orElse(0L);
            return telemetryRepository.countByIdGreaterThan(lastId);
        } catch (Exception e) {
            return 0L;
        }
    }

    public Map<String, Object> getCursorSummary() {
        Map<String, Object> summary = new LinkedHashMap<>();
        summary.put("mqttEnabled", props.mqttEnabled());
        summary.put("mqttConnected", isConnected());
        summary.put("brokerUrl", props.mqttBrokerUrl());
        summary.put("overlapSeconds", props.overlapSeconds());
        summary.put("publishedMessages", publishedMessages.get());
        summary.put("overlapReplays", overlapReplays.get());
        summary.put("publishFailures", publishFailures.get());
        summary.put("pendingBacklog", getPendingBacklog());
        try {
            cursorRepository.findById(props.cursorName()).ifPresent(c -> {
                summary.put("lastPubId", c.getLastPubId());
                summary.put("lastPubTime", c.getLastPubTime().toString());
            });
        } catch (Exception ignored) {
            // DB unavailable
        }
        return summary;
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
                log.debug("Error closing Edge Relay MQTT client: {}", e.getMessage());
            }
        }
    }
}
