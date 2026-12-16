package com.fpt.kepware.service;

import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.Executor;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

import com.fpt.kepware.config.MqttProperties;
import com.fpt.kepware.config.MqttProperties.TopicSubscription;
import com.fpt.kepware.dto.PublishMode;

import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;

import org.eclipse.paho.client.mqttv3.IMqttClient;
import org.eclipse.paho.client.mqttv3.IMqttDeliveryToken;
import org.eclipse.paho.client.mqttv3.IMqttMessageListener;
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
import org.springframework.stereotype.Service;

/**
 * Subscribes to configured (and dynamically added) MQTT topics using per-topic
 * {@link IMqttMessageListener} callbacks. Telemetry topics configured under
 * {@code mqtt.subscriptions} route to {@link TelemetryProcessingService} (the MQTT inbox, which acks
 * only after the landing rows commit) with their bound {@link PublishMode}; additional topics can attach
 * custom listeners.
 */
@Service
public class MqttSubscriberService implements MqttCallbackExtended {

    private static final Logger log = LoggerFactory.getLogger(MqttSubscriberService.class);

    private record RegisteredSubscription(TopicSubscription config, IMqttMessageListener listener) {
    }

    private final MqttProperties props;
    private final TelemetryProcessingService processor;
    private final @Nullable PipelineHealthMonitor healthMonitor;
    private final Map<String, RegisteredSubscription> subscriptions =
            Collections.synchronizedMap(new LinkedHashMap<>());

    private final ScheduledExecutorService connector = Executors.newSingleThreadScheduledExecutor(r -> {
        Thread t = new Thread(r, "mqtt-connector");
        t.setDaemon(true);
        return t;
    });
    private final Executor subscribeExecutor;

    private volatile IMqttClient client;
    private volatile boolean shuttingDown;

    public MqttSubscriberService(MqttProperties props, TelemetryProcessingService processor) {
        this(props, processor, null, null, null);
    }

    @Autowired
    public MqttSubscriberService(
            MqttProperties props,
            TelemetryProcessingService processor,
            @Nullable PipelineHealthMonitor healthMonitor) {
        this(props, processor, null, null, healthMonitor);
    }

    MqttSubscriberService(MqttProperties props, TelemetryProcessingService processor, IMqttClient client) {
        this(props, processor, client, Runnable::run, null);
    }

    MqttSubscriberService(
            MqttProperties props,
            TelemetryProcessingService processor,
            IMqttClient client,
            Executor subscribeExecutor) {
        this(props, processor, client, subscribeExecutor, null);
    }

    MqttSubscriberService(
            MqttProperties props,
            TelemetryProcessingService processor,
            IMqttClient client,
            Executor subscribeExecutor,
            @Nullable PipelineHealthMonitor healthMonitor) {
        this.props = props;
        this.processor = processor;
        this.healthMonitor = healthMonitor;
        this.client = client;
        this.subscribeExecutor = subscribeExecutor != null ? subscribeExecutor : this.connector;
        for (TopicSubscription sub : props.subscriptions()) {
            this.subscriptions.put(sub.topic(), new RegisteredSubscription(sub, telemetryListener(sub.mode())));
        }
    }

    @PostConstruct
    public void start() {
        if (!props.enabled()) {
            log.info("MQTT subscriber is disabled (mqtt.enabled=false)");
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
                // Ack only after the data is stored (see telemetryListener); un-acked messages are redelivered.
                client.setManualAcks(true);
            }
            if (client.isConnected()) {
                return;
            }
            MqttConnectOptions options = new MqttConnectOptions();
            options.setAutomaticReconnect(true);
            // Persistent session: the broker keeps QoS 1/2 messages for this client id while we are down.
            options.setCleanSession(false);
            options.setConnectionTimeout(10);
            options.setKeepAliveInterval(30);
            if (props.username() != null && !props.username().isBlank()) {
                options.setUserName(props.username());
                options.setPassword(props.password() == null ? new char[0] : props.password().toCharArray());
            }

            log.info("Connecting to MQTT broker {} as clientId={}...", props.brokerUrl(), props.clientId());
            client.connect(options);
        } catch (MqttException e) {
            log.warn("Could not connect to MQTT broker {} ({}). Retrying in {} ms...",
                    props.brokerUrl(), e.getMessage(), props.reconnectDelayMs());
            connector.schedule(this::connectWithRetry, props.reconnectDelayMs(), TimeUnit.MILLISECONDS);
        }
    }

    @Override
    public void connectComplete(boolean reconnect, String serverURI) {
        log.info("MQTT {} to {}", reconnect ? "reconnected" : "connected", serverURI);
        if (healthMonitor != null) {
            healthMonitor.onMqttConnected();
        }
        if (!shuttingDown) {
            // Offload subscribe() from Paho's CommsCallback thread so queued persistent-session
            // PUBLISH packets can drain without deadlocking CommsReceiver -> CommsCallback.
            subscribeExecutor.execute(this::resubscribeAll);
        }
    }

    private void resubscribeAll() {
        IMqttClient activeClient = this.client;
        if (shuttingDown || activeClient == null) {
            return;
        }
        List<RegisteredSubscription> active = snapshotRegistrations();
        if (active.isEmpty()) {
            log.warn("No MQTT topic subscriptions configured under mqtt.subscriptions");
            return;
        }
        try {
            String[] topics = new String[active.size()];
            int[] qos = new int[active.size()];
            IMqttMessageListener[] listeners = new IMqttMessageListener[active.size()];
            for (int i = 0; i < active.size(); i++) {
                RegisteredSubscription entry = active.get(i);
                topics[i] = entry.config().topic();
                qos[i] = entry.config().effectiveQos(props.qos());
                listeners[i] = entry.listener();
            }
            activeClient.subscribe(topics, qos, listeners);
            log.info("Subscribed to {} MQTT topic(s): {}", active.size(), getSubscriptions());
        } catch (MqttException e) {
            log.error("Failed to subscribe to MQTT topics: {}", e.getMessage(), e);
        }
    }

    /** Returns an immutable snapshot of all configured/active topic subscriptions. */
    public List<TopicSubscription> getSubscriptions() {
        return snapshotRegistrations().stream()
                .map(RegisteredSubscription::config)
                .toList();
    }

    /** Registers a telemetry topic subscription using the default telemetry pipeline listener. */
    public void subscribe(String topic, PublishMode mode) {
        subscribe(TopicSubscription.of(topic, mode));
    }

    /** Registers a telemetry topic subscription using the default telemetry pipeline listener. */
    public void subscribe(TopicSubscription subscription) {
        Objects.requireNonNull(subscription, "subscription must not be null");
        register(subscription, telemetryListener(subscription.mode()));
    }

    /** Registers a topic with a custom {@link IMqttMessageListener} (survives reconnects). */
    public void subscribe(String topic, int qos, IMqttMessageListener listener) {
        subscribe(new TopicSubscription(topic, null, qos), listener);
    }

    /** Registers a topic subscription with a custom {@link IMqttMessageListener} (survives reconnects). */
    public void subscribe(TopicSubscription subscription, IMqttMessageListener listener) {
        Objects.requireNonNull(subscription, "subscription must not be null");
        Objects.requireNonNull(listener, "listener must not be null");
        register(subscription, safeListener((topic, message) -> {
            try {
                listener.messageArrived(topic, message);
            } finally {
                ack(message); // custom listeners are synchronous: done (or failed for good) once they return
            }
        }));
    }

    /** {@code safeListener} must already be exception-safe and ack its messages. */
    private void register(TopicSubscription subscription, IMqttMessageListener safeListener) {
        subscriptions.put(subscription.topic(), new RegisteredSubscription(subscription, safeListener));

        IMqttClient activeClient = this.client;
        if (activeClient != null && activeClient.isConnected()) {
            int effectiveQos = subscription.effectiveQos(props.qos());
            try {
                activeClient.subscribe(subscription.topic(), effectiveQos, safeListener);
                log.info("Dynamically subscribed to MQTT topic '{}' (mode={}, qos={})",
                        subscription.topic(), subscription.mode(), effectiveQos);
            } catch (MqttException e) {
                throw new IllegalStateException("Failed to subscribe to MQTT topic: " + subscription.topic(), e);
            }
        }
    }

    /** Removes a topic subscription and unsubscribes from the broker if currently connected. */
    public boolean unsubscribe(String topic) {
        if (topic == null || topic.isBlank()) {
            return false;
        }
        RegisteredSubscription removed = subscriptions.remove(topic.trim());
        if (removed == null) {
            return false;
        }
        IMqttClient activeClient = this.client;
        if (activeClient != null && activeClient.isConnected()) {
            try {
                activeClient.unsubscribe(removed.config().topic());
                log.info("Dynamically unsubscribed from MQTT topic '{}'", removed.config().topic());
            } catch (MqttException e) {
                throw new IllegalStateException(
                        "Failed to unsubscribe from MQTT topic: " + removed.config().topic(), e);
            }
        }
        return true;
    }

    @Override
    public void connectionLost(Throwable cause) {
        log.warn("MQTT connection lost: {}", cause == null ? "unknown" : cause.getMessage());
        if (healthMonitor != null) {
            healthMonitor.onMqttDisconnected("MQTT_CONNECTION_LOST");
        }
    }

    @Override
    public void messageArrived(String topic, MqttMessage message) {
        // Persistent-session messages can arrive before subscribe() registers per-topic listeners;
        // route them by matching the configured topic filters instead of dropping them.
        boolean matched = false;
        for (RegisteredSubscription entry : snapshotRegistrations()) {
            if (MqttTopic.isMatched(entry.config().topic(), topic)) {
                matched = true;
                try {
                    entry.listener().messageArrived(topic, message);
                } catch (Exception e) {
                    log.error("Unexpected error routing MQTT message on topic '{}': {}", topic, e.getMessage(), e);
                }
            }
        }
        if (!matched) {
            log.warn("Received MQTT message on topic '{}' with no registered listener; acking and ignoring it", topic);
            ack(message); // otherwise it would hold a broker in-flight slot forever
        }
    }

    @Override
    public void deliveryComplete(IMqttDeliveryToken token) {
        // Subscriber only
    }

    public boolean isConnected() {
        return client != null && client.isConnected();
    }

    private IMqttMessageListener telemetryListener(PublishMode mode) {
        return safeListener((topic, message) -> {
            String payload = new String(message.getPayload(), StandardCharsets.UTF_8);
            processor.processMessage(topic, mode, payload, () -> ack(message));
        });
    }

    /** Sends PUBACK/PUBCOMP. Safe to call from any thread; a failed ack only causes a redelivery. */
    private void ack(MqttMessage message) {
        IMqttClient activeClient = this.client;
        if (message.getQos() == 0 || activeClient == null) {
            return;
        }
        try {
            activeClient.messageArrivedComplete(message.getId(), message.getQos());
        } catch (Exception e) {
            log.warn("Could not ack MQTT message id={} ({}); broker will redeliver it", message.getId(), e.getMessage());
        }
    }

    /** Guards Paho's callback thread against uncaught exceptions that would drop the connection. */
    private IMqttMessageListener safeListener(IMqttMessageListener delegate) {
        return (topic, message) -> {
            try {
                delegate.messageArrived(topic, message);
            } catch (Exception e) {
                log.error("Unexpected error processing MQTT message on topic '{}': {}", topic, e.getMessage(), e);
            }
        };
    }

    private List<RegisteredSubscription> snapshotRegistrations() {
        synchronized (subscriptions) {
            return List.copyOf(subscriptions.values());
        }
    }

    @PreDestroy
    public void stop() {
        shuttingDown = true;
        // A message still waiting for PostgreSQL gives up without an ack; the broker redelivers it on restart.
        processor.stopRetrying();
        connector.shutdownNow();
        if (client != null) {
            try {
                if (client.isConnected()) {
                    client.disconnectForcibly(2000);
                }
                client.close();
            } catch (MqttException e) {
                log.debug("Error closing MQTT client: {}", e.getMessage());
            }
        }
    }
}
